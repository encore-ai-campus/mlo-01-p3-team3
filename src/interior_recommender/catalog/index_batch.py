"""Embed approved service product images and activate a new search index (recommender-side batch).

The batch replaces the planned ad-server "product embedding Consumer + index manager" until that
server exists: it reads approved images from MySQL, embeds them with the local open_clip model,
writes an immutable vector export version and, in one MySQL transaction, registers
``product_embeddings`` rows and switches the scope's ACTIVE ``search_index_versions`` row.
It writes no other table and never calls an external API.

Layers in this module:
- domain (pure, unit-tested): ``embedding_id``, ``select_assets``, ``plan_build``, ``export_manifest``, ``index_record``.
- infrastructure: ``VectorStore`` (versioned export folders), ``MySQLIndexWriter`` (one write transaction);
  reads go through ``server.connect`` (read-only snapshot) and ``server.object_store``.
- application: ``run`` assembles read -> plan -> embed -> write files -> commit.
- presentation: ``main`` (CLI parsing only).

Vector store: a folder of versions ``v000001/ v000002/ ...``, each a full export in the
``delta-image-vectors-export-v1`` format read by ``DeltaVectors``. The store URI is recorded as the
export's ``delta_path``. Versions are append-only: a vector written at version v stays valid at every
later version, so registry rows keep the version they were first written at.
"""
from datetime import datetime, timezone
import argparse
import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import tempfile
import time
from uuid import NAMESPACE_URL, uuid5

import numpy as np

from ..assets import checksum, read_json, write_json
from .server import (CONTRACT, VECTOR_CONTRACT, DeltaVectors, ServerCatalogError, approved, canonical, configuration,
                     connect, mysql_options, object_store, parsed)

VECTOR_TABLE = 'silver.product_image_vectors'
BUILDER = 'catalog.index_batch-v1'
VERSION_DIR = re.compile(r'v(\d{6})')


# ---------------------------------------------------------------- domain

def embedding_id(image_checksum, model):
    """Content identity of one vector: same file + same model contract -> same id (matches local_seed)."""
    return hashlib.sha256(canonical([image_checksum, *model]).encode()).hexdigest()


def registry_id(asset_id, vector_id):
    return uuid5(NAMESPACE_URL, CONTRACT + ':' + asset_id + ':' + vector_id).hex


def embeddable(image):
    """An image link whose file may be embedded: current, available and EMBEDDING-approved twice."""
    return (image['product_status'] == 'ACTIVE' and bool(image['catalog_ready']) and bool(image['image_active'])
            and image['asset_status'] == 'AVAILABLE' and approved(image['usage_review_json'], 'EMBEDDING')
            and approved(image['usage_policy_json'], 'EMBEDDING'))


def select_assets(images):
    """Group approved links by asset. Returns ({asset_id: image row}, plan_ids, skipped link count).

    One approved link is enough to embed a file; recommendation still checks every link on export.
    """
    assets, plans, skipped = {}, set(), 0
    for image in images:
        if not embeddable(image):
            skipped += 1
            continue
        plans.add(parsed(image['gold_snapshot_ref_json'])['plan_id'])
        known = assets.get(image['asset_id'])
        if known and known['image_checksum'] != image['image_checksum']:
            raise ServerCatalogError('ASSET_CHECKSUM_CONFLICT')
        assets.setdefault(image['asset_id'], image)
    return assets, plans, skipped


def plan_build(assets, registry, previous, model, store_uri, version):
    """Decide what to embed, reuse and register for the next export version.

    ``registry``: existing product_embeddings rows of this model contract, keyed by asset_id.
    ``previous``: None, or dict(version=int, rows={vector_id: mapping row}) of the ACTIVE export when
    it lives in this store. ``version`` is the export version to write (chosen by the caller from the
    store). Returns a dict; ``up_to_date`` means no file or database write is needed.
    """
    reuse = previous['rows'] if previous else {}
    entries, inserts, updates = {}, [], []
    for asset_id, image in sorted(assets.items()):
        digest = image['image_checksum']
        vector_id = embedding_id(digest, model)
        source = 'reuse' if vector_id in reuse else 'embed'
        written = reuse[vector_id]['written_version'] if source == 'reuse' else version
        entries.setdefault(vector_id, dict(vector_id=vector_id, image_checksum=digest, source=source, asset=image,
                                           written_version=written))
        row = registry.get(asset_id)
        if row is not None and row['image_checksum'] != digest:
            raise ServerCatalogError('REGISTRY_CHECKSUM_CONFLICT')
        ref = parsed(row['vector_ref_json']) if row else {}
        current = (source == 'reuse' and row is not None and row['status'] == 'READY' and ref.get('path') == store_uri
                   and ref.get('embedding_id') == vector_id and ref.get('table') == VECTOR_TABLE
                   and ref.get('version') == reuse[vector_id]['written_version'])
        if current:
            continue
        new_ref = dict(table=VECTOR_TABLE, path=store_uri, version=written, embedding_id=vector_id)
        if row is None:
            inserts.append(dict(id=registry_id(asset_id, vector_id), asset_id=asset_id, image_checksum=digest,
                                model_version=model[0], preprocessing_version=model[1], dimension=model[2],
                                vector_ref_json=new_ref, status='READY'))
        else:
            updates.append(dict(id=row['id'], vector_ref_json=new_ref, status='READY'))
    if not entries:
        raise ServerCatalogError('NO_APPROVED_EMBEDDING_IMAGES')
    up_to_date = previous is not None and set(entries) == set(reuse) and not inserts and not updates
    return dict(version=previous['version'] if up_to_date else version, up_to_date=up_to_date,
                entries=[entries[k] for k in sorted(entries)], inserts=inserts, updates=updates,
                embed=sum(e['source'] == 'embed' for e in entries.values()),
                reused=sum(e['source'] == 'reuse' for e in entries.values()))


def export_manifest(store_uri, version, model, count, vectors_checksum, mapping_checksum):
    return dict(contract=VECTOR_CONTRACT, delta_path=store_uri, delta_version=version, model_version=model[0],
                preprocessing_version=model[1], dimension=model[2], count=count, vectors_file='vectors.npy',
                vectors_checksum=vectors_checksum, mapping_file='mapping.jsonl', mapping_checksum=mapping_checksum)


def index_record(manifest, scope, plans):
    export_checksum = checksum(canonical(manifest).encode())
    return dict(id=uuid5(NAMESPACE_URL, CONTRACT + ':' + scope + ':' + export_checksum).hex, scope=scope,
                model_version=manifest['model_version'], preprocessing_version=manifest['preprocessing_version'],
                dimension=manifest['dimension'],
                manifest_json=dict(contract=CONTRACT, vector_export_checksum=export_checksum,
                                   delta_path=manifest['delta_path'], delta_version=manifest['delta_version'],
                                   vectors_checksum=manifest['vectors_checksum'],
                                   mapping_checksum=manifest['mapping_checksum'], builder=BUILDER,
                                   publication_plan_ids=sorted(plans)))


# ---------------------------------------------------------------- infrastructure

def _npy_bytes(matrix):
    stream = io.BytesIO()
    np.save(stream, np.ascontiguousarray(matrix, dtype=np.float32), allow_pickle=False)
    return stream.getvalue()


class VectorStore:
    """Append-only folder of export versions; a version folder appears only when complete."""

    def __init__(self, root, uri):
        self.root, self.uri = Path(root).resolve(), uri
        if not isinstance(uri, str) or not uri:
            raise ServerCatalogError('VECTOR_STORE_CONFIG_INVALID')

    def path(self, version):
        return self.root / f'v{version:06d}'

    def previous(self, active, model):
        """Rows of the ACTIVE export when it is a version of this store, else None (full rebuild)."""
        if not active:
            return None
        m = parsed(active['manifest_json'])
        if (m.get('delta_path') != self.uri or (active['model_version'], active['preprocessing_version'],
                                                active['dimension']) != model):
            return None
        manifest = self.path(m['delta_version']) / 'manifest.json'
        if not manifest.is_file() or checksum(canonical(read_json(manifest)).encode()) != m.get('vector_export_checksum'):
            raise ServerCatalogError('ACTIVE_VECTOR_EXPORT_MISSING_OR_CHANGED')
        export = DeltaVectors(manifest, dict(embedding_model=model[0], preprocessing_version=model[1], dimension=model[2]))
        rows = {k: dict(v, written_version=v.get('written_version', export.manifest['delta_version']))
                for k, v in export.rows.items()}
        return dict(version=m['delta_version'], rows=rows, vectors=export.vectors)

    def versions(self):
        if not self.root.is_dir():
            return []
        return sorted(int(m.group(1)) for p in self.root.iterdir() if (m := VERSION_DIR.fullmatch(p.name)))

    def matches(self, version, entries, config):
        """True when an uncommitted version folder holds exactly these vectors under this model contract."""
        try:
            export = DeltaVectors(self.path(version) / 'manifest.json', config)
        except (ServerCatalogError, OSError, ValueError, KeyError):
            return False
        ordered = [(r['embedding_id'], r.get('written_version')) for r in sorted(export.rows.values(), key=lambda r: r['row'])]
        # Registry references use each entry's written version, so the folder must carry the same ones.
        return (export.manifest.get('delta_path') == self.uri
                and ordered == [(e['vector_id'], e['written_version']) for e in entries])

    def write(self, version, matrix, mapping, manifest):
        target = self.path(version)
        self.root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix='.build-', dir=self.root) as temporary:
            ready = Path(temporary) / 'ready'
            ready.mkdir()
            (ready / 'vectors.npy').write_bytes(_npy_bytes(matrix))
            (ready / 'mapping.jsonl').write_bytes(mapping)
            write_json(ready / 'manifest.json', manifest)
            ready.rename(target)  # Fails if another run created the version meanwhile.
        return target / 'manifest.json'


class MySQLIndexWriter:
    """The only writer: product_embeddings and search_index_versions, in one transaction."""

    def __init__(self, config):
        self.config = config

    def commit(self, scope, expected_active, inserts, updates, index):
        import pymysql
        options = dict(mysql_options(self.config['mysql']), read_timeout=60, write_timeout=60)
        connection = pymysql.connect(**options)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        try:
            with connection.cursor() as cursor:
                cursor.execute("SET time_zone = '+00:00'")
                # Row locks cannot serialize the first activation (no ACTIVE row yet): a named lock per
                # scope does, and needs no extra privilege.
                cursor.execute('SELECT GET_LOCK(%s, 30) AS got', ('pj3_index_batch:' + scope,))
                if cursor.fetchall()[0]['got'] != 1:
                    raise ServerCatalogError('INDEX_BATCH_LOCK_TIMEOUT')
                cursor.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
                cursor.execute('START TRANSACTION')
                cursor.execute('SELECT id FROM search_index_versions WHERE scope=%s AND status=%s FOR UPDATE',
                               (scope, 'ACTIVE'))
                active = [r['id'] for r in cursor.fetchall()]
                if active != ([expected_active] if expected_active else []):
                    raise ServerCatalogError('ACTIVE_INDEX_CHANGED_DURING_BATCH')
                for row in inserts:
                    cursor.execute('INSERT INTO product_embeddings (id,asset_id,image_checksum,model_version,'
                                   'preprocessing_version,dimension,vector_ref_json,status,created_at) '
                                   'VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                                   (row['id'], row['asset_id'], row['image_checksum'], row['model_version'],
                                    row['preprocessing_version'], row['dimension'], canonical(row['vector_ref_json']),
                                    row['status'], now))
                for row in updates:
                    cursor.execute('UPDATE product_embeddings SET vector_ref_json=%s,status=%s WHERE id=%s',
                                   (canonical(row['vector_ref_json']), row['status'], row['id']))
                    if cursor.rowcount != 1 and not self._unchanged(cursor, row):
                        raise ServerCatalogError('REGISTRY_ROW_MISSING')
                cursor.execute('SELECT status FROM search_index_versions WHERE id=%s FOR UPDATE', (index['id'],))
                found = cursor.fetchall()
                if found and found[0]['status'] not in {'READY', 'RETIRED'}:
                    raise ServerCatalogError('INDEX_VERSION_STATE_INVALID')
                if not found:
                    cursor.execute('INSERT INTO search_index_versions (id,scope,model_version,preprocessing_version,'
                                   'dimension,manifest_json,status,activated_at,created_at) '
                                   'VALUES (%s,%s,%s,%s,%s,%s,%s,NULL,%s)',
                                   (index['id'], index['scope'], index['model_version'], index['preprocessing_version'],
                                    index['dimension'], canonical(index['manifest_json']), 'READY', now))
                if expected_active:
                    cursor.execute('UPDATE search_index_versions SET status=%s WHERE id=%s', ('RETIRED', expected_active))
                cursor.execute('UPDATE search_index_versions SET status=%s,activated_at=%s WHERE id=%s',
                               ('ACTIVE', now, index['id']))
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()  # Closing the session also releases the named lock.

    @staticmethod
    def _unchanged(cursor, row):
        cursor.execute('SELECT vector_ref_json,status FROM product_embeddings WHERE id=%s', (row['id'],))
        found = cursor.fetchall()
        return bool(found) and parsed(found[0]['vector_ref_json']) == row['vector_ref_json'] and found[0]['status'] == row['status']


def read_state(source, model):
    """Read-only snapshot: approved images, registry rows of this model, the scope's ACTIVE index."""
    images = list(source.bootstrap_images())
    registry, after = {}, ''
    while True:
        rows = source.all('SELECT id,asset_id,image_checksum,vector_ref_json,status FROM product_embeddings '
                          'WHERE model_version=%s AND preprocessing_version=%s AND dimension=%s AND id>%s '
                          'ORDER BY id LIMIT 500', (*model, after))
        if not rows:
            break
        for row in rows:
            if row['asset_id'] in registry:
                raise ServerCatalogError('REGISTRY_DUPLICATE_FOR_ASSET')
            registry[row['asset_id']] = row
        after = rows[-1]['id']
    active = source.all('SELECT id,model_version,preprocessing_version,dimension,manifest_json FROM search_index_versions '
                        'WHERE scope=%s AND status=%s LIMIT 2', (source.config['scope'], 'ACTIVE'))
    if len(active) > 1:
        raise ServerCatalogError('ACTIVE_INDEX_AMBIGUOUS')
    return images, registry, (active[0] if active else None)


# ---------------------------------------------------------------- application

def run(config, *, adapter=None, objects=None, writer=None, source_factory=connect, batch_size=32, progress=print,
        dry_run=False):
    model = (config['embedding_model'], config['preprocessing_version'], config['dimension'])
    store_cfg = config.get('vector_store') or {}
    store = VectorStore(store_cfg.get('root', ''), store_cfg.get('uri'))
    with source_factory(config) as source:
        images, registry, active = read_state(source, model)
        assets, plans, skipped = select_assets(images)
        for plan_id in sorted(plans):
            if not source.publication_complete(plan_id):
                raise ServerCatalogError('PUBLICATION_NOT_COMPLETE')
    previous = store.previous(active, model)
    versions = store.versions()
    latest = versions[-1] if versions else 0
    active_version = previous['version'] if previous else None
    build = plan_build(assets, registry, previous, model, store.uri, latest + 1)
    resume = False
    if not build['up_to_date'] and latest and latest != active_version:
        # The newest folder was never activated: resume it only if it is exactly this plan.
        candidate = plan_build(assets, registry, previous, model, store.uri, latest)
        if store.matches(latest, candidate['entries'], config):
            build, resume = candidate, True
    summary = dict(links_skipped=skipped, assets=len(assets), vectors=len(build['entries']), embed=build['embed'],
                   reused=build['reused'], registry_inserts=len(build['inserts']), registry_updates=len(build['updates']),
                   version=build['version'], resumed=resume, previous_index=active['id'] if active else None, api_calls=0)
    if build['up_to_date']:
        return dict(status='UP_TO_DATE', index_id=active['id'], **summary)
    if dry_run:
        return dict(status='PLAN_ONLY', database_writes=0, **summary)

    entries = build['entries']
    matrix = np.zeros((len(entries), model[2]), dtype=np.float32)
    started = time.monotonic()
    if resume:
        # A crash after the files but before the commit: the identical export is reused as is.
        manifest_path = store.path(build['version']) / 'manifest.json'
        manifest = DeltaVectors(manifest_path, config).manifest
    else:
        objects = objects or object_store(config)
        if build['embed']:
            from ..adapters.open_clip import OpenClipAdapter, is_local_embedding
            from ..config import Settings
            if not is_local_embedding(model[0]):
                raise ServerCatalogError('LOCAL_EMBEDDING_MODEL_REQUIRED')
            adapter = adapter or OpenClipAdapter(Settings(embedding_model=model[0], dimension=model[2],
                                                          preprocessing_version=model[1]))
        positions = {e['vector_id']: n for n, e in enumerate(entries)}
        for n, entry in enumerate(entries):
            if entry['source'] == 'reuse':
                matrix[n] = previous['vectors'][previous['rows'][entry['vector_id']]['row']]
        pending = [e for e in entries if e['source'] == 'embed']
        try:
            for start in range(0, len(pending), batch_size):
                group = pending[start:start + batch_size]
                blobs = [objects.original(e['asset']) for e in group]  # checksum-verified bytes
                vectors = np.asarray(adapter.embed_batch(blobs), dtype=np.float32)
                if vectors.shape != (len(group), model[2]) or not np.isfinite(vectors).all():
                    raise ServerCatalogError('EMBEDDING_OUTPUT_INVALID')
                norms = np.linalg.norm(vectors, axis=1, keepdims=True)
                if not (np.isfinite(norms).all() and (norms > 1e-6).all()):
                    raise ServerCatalogError('EMBEDDING_OUTPUT_INVALID')
                vectors /= norms
                for entry, values in zip(group, vectors):
                    matrix[positions[entry['vector_id']]] = values
                progress(f'[{start + len(group)}/{len(pending)}] embedded')
        finally:
            if adapter is not None:
                adapter.close()
        mapping = ''.join(json.dumps(dict(row=n, embedding_id=e['vector_id'], image_checksum=e['image_checksum'],
                                          preprocessed_checksum=e['image_checksum'],
                                          record_hash=hashlib.sha256(matrix[n].tobytes()).hexdigest(),
                                          written_version=e['written_version']), sort_keys=True) + '\n'
                          for n, e in enumerate(entries)).encode()
        manifest = export_manifest(store.uri, build['version'], model, len(entries),
                                   checksum(_npy_bytes(matrix)), checksum(mapping))
        manifest_path = store.write(build['version'], matrix, mapping, manifest)
    index = index_record(manifest, config['scope'], plans)
    (writer or MySQLIndexWriter(config)).commit(config['scope'], active['id'] if active else None,
                                               build['inserts'], build['updates'], index)
    return dict(status='ACTIVATED', index_id=index['id'], vectors_manifest=str(manifest_path),
                embedding_seconds=round(time.monotonic() - started, 1), **summary)


# ---------------------------------------------------------------- presentation

def main(argv=None):
    parser = argparse.ArgumentParser(description='승인된 서비스 상품 이미지를 로컬 open_clip으로 임베딩하고 '
                                                 'product_embeddings 등록과 검색 인덱스 ACTIVE 전환을 한다(API 호출 없음)')
    parser.add_argument('--config', type=Path, required=True, help='쓰기 전용 계정의 보호 설정 파일(vector_store 포함)')
    parser.add_argument('--batch-size', type=int, default=32, help='한 번에 임베딩할 이미지 수(메모리와 속도 조절)')
    parser.add_argument('--dry-run', action='store_true', help='계획만 출력하고 파일·DB에 쓰지 않음')
    args = parser.parse_args(argv)
    if args.batch_size < 1:
        parser.error('--batch-size must be positive')
    try:
        print(canonical(run(configuration(args.config), batch_size=args.batch_size, dry_run=args.dry_run,
                            progress=lambda line: print(line, flush=True))))
        return 0
    except Exception as exc:
        print(canonical(dict(status='FAILED', error_code=str(exc) if isinstance(exc, ServerCatalogError) else type(exc).__name__)))
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
