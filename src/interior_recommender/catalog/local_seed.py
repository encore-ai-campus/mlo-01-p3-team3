"""Development seed: copy a file catalog snapshot into a local *_local MySQL with the service schema.

The result exercises the real MySQL -> export -> worker -> LiveGuard path offline. It is test-only data:
approvals carry a ``test-only://`` evidence reference and it must never target a service database.

Layers in this module:
- ``build_seed``: pure row/vector construction from snapshot files (unit-tested without MySQL).
- ``MySQLSeedTarget``: infrastructure writer (DDL apply, guarded replace in one transaction).
- ``seed``: use case that writes the vector export and rows in order.
- ``main``: CLI parsing only.
"""
from datetime import datetime, timedelta, timezone
import argparse
import hashlib
import json
from pathlib import Path
import re
from uuid import NAMESPACE_URL, uuid5

import numpy as np

from ..assets import checksum, read_json, write_json
from ..domain.product_links import comparison_url
from .server import (CONTRACT, LOCAL_HOSTS, VECTOR_CONTRACT, LocalObjects, ServerCatalogError, canonical, configuration,
                     mysql_options)

SEED_VERSION = 'local-snapshot-seed-v1'
VECTOR_TABLE = 'silver.product_image_vectors'
SCHEMA_FILE = Path(__file__).with_name('sql') / 'local_service_schema.sql'
# Delete order respects foreign keys; insert order is the reverse.
TABLE_ORDER = ('product_link_observations', 'product_embeddings', 'search_index_versions', 'product_images',
               'products', 'assets', 'categories', 'pipeline_publications')
FOREIGN_TABLES = ('offers', 'offer_snapshots', 'pipeline_publication_guards', 'pipeline_product_versions',
                  'pipeline_publication_staging')
UNKNOWN = 'UNKNOWN'


def _id(kind, key):
    return uuid5(NAMESPACE_URL, f'{SEED_VERSION}:{kind}:{key}').hex


def _stamp(value):
    stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if stamp.tzinfo is None:
        raise ServerCatalogError('SEED_TIMESTAMP_INVALID')
    return stamp.astimezone(timezone.utc).replace(tzinfo=None)


def _approval(scopes, evidence):
    return dict(decision='APPROVED', scopes=sorted(scopes), evidence_ref=evidence, test_only=True)


def _attributes(row):
    """Single normalized snapshot values become confirmed product-level Gold attributes."""
    result = []
    for field in ('color', 'material', 'shape'):
        if row.get(field):
            result.append(dict(attribute_name=field.upper(), codes=[row[field]], attribute_status='CONFIRMED',
                               measurement_target='PRODUCT', option_status='NO_OPTION_CONFIRMED',
                               source_evidence_key=f'{SEED_VERSION}:{field}'))
    return result


def build_seed(snapshot_dir, config, *, link_valid_until):
    """Return deterministic rows plus the vector export, given the snapshot and catalog config."""
    snapshot_dir = Path(snapshot_dir).resolve()
    data = read_json(snapshot_dir / 'products.json')
    if (data.get('embedding_model'), data.get('preprocessing_version'), data.get('dimension')) != (
            config['embedding_model'], config['preprocessing_version'], config['dimension']):
        # Never relabel vectors made by one model as another model's vectors.
        raise ServerCatalogError('SNAPSHOT_EMBEDDING_CONTRACT_MISMATCH')
    vector_path = snapshot_dir / data['vectors_file']
    if checksum(vector_path.read_bytes()) != data['vectors_checksum']:
        raise ServerCatalogError('SNAPSHOT_VECTOR_CHECKSUM_MISMATCH')
    matrix = np.load(vector_path, allow_pickle=False)
    rows = data['products']
    if matrix.shape != (len(rows), config['dimension']):
        raise ServerCatalogError('SNAPSHOT_VECTOR_SHAPE_INVALID')
    manifest = read_json(snapshot_dir / 'manifest.json')
    at = _stamp(manifest['created_at'])
    objects = config['objects']
    bucket = objects['bucket']
    plan_id = hashlib.sha256(canonical(dict(seed=SEED_VERSION, products=checksum((snapshot_dir / 'products.json').read_bytes()),
        vectors=data['vectors_checksum'], scope=config['scope'])).encode()).hexdigest()
    reference = dict(plan_id=plan_id, seed=SEED_VERSION, test_only=True)
    evidence = 'test-only://' + SEED_VERSION + '/' + snapshot_dir.name
    approval = _approval({'RECOMMENDATION', 'EMBEDDING'}, evidence)
    model = (config['embedding_model'], config['preprocessing_version'], config['dimension'])

    # Images: one asset and one vector per unique file; every relation of a file must share its vector.
    images = {}
    for n, row in enumerate(rows):
        name = Path(row['image']).name
        if Path(row['image']).as_posix() != 'images/' + name:
            raise ServerCatalogError('SNAPSHOT_IMAGE_PATH_INVALID')
        image = images.get(row['image_checksum'])
        if image is None:
            raw = (snapshot_dir / row['image']).read_bytes()
            if checksum(raw) != row['image_checksum']:
                raise ServerCatalogError('SNAPSHOT_IMAGE_CHECKSUM_MISMATCH')
            from PIL import Image
            from io import BytesIO
            with Image.open(BytesIO(raw)) as decoded:
                width, height = decoded.size
            images[row['image_checksum']] = image = dict(key='images/' + name, row=n, size=len(raw), width=width, height=height)
        elif not np.allclose(matrix[image['row']], matrix[n], atol=1e-6):
            raise ServerCatalogError('SNAPSHOT_VECTOR_CONFLICT')

    # Vector export in the fixed Delta export format read by DeltaVectors.
    digests = sorted(images)
    embedding_ids = {d: hashlib.sha256(canonical([d, *model]).encode()).hexdigest() for d in digests}
    vectors = np.stack([matrix[images[d]['row']] for d in digests]).astype(np.float32)
    norms = np.linalg.norm(vectors, axis=1)
    if not np.isfinite(vectors).all() or not np.allclose(norms, 1, atol=1e-4):
        raise ServerCatalogError('SNAPSHOT_VECTOR_NOT_NORMALIZED')
    mapping = [dict(row=n, embedding_id=embedding_ids[d], image_checksum=d, preprocessed_checksum=d,
                    record_hash=hashlib.sha256(vectors[n].tobytes()).hexdigest()) for n, d in enumerate(digests)]
    delta_path = 'local-seed://' + snapshot_dir.name

    categories = {}
    for code in sorted({r['category_code'] or UNKNOWN for r in rows}):
        # UNKNOWN stays unrecognized: the service never recommends an unclassified product.
        categories[code] = dict(id=_id('category', code), code=code, name=code, active=1,
                                recognition_enabled=int(code != UNKNOWN))
    assets = {d: dict(id=_id('asset', d), owner_id=None, kind='PRODUCT_IMAGE', bucket=bucket, object_key=i['key'],
        content_type='image/png', size_bytes=i['size'], width_px=i['width'], height_px=i['height'], checksum=d,
        status='AVAILABLE', usage_policy_json=approval, created_at=at, updated_at=at) for d, i in images.items()}

    grouped = {}
    for row in rows:
        grouped.setdefault(row['product_id'], []).append(row)
    products, product_images, links = [], [], []
    for product_id in sorted(grouped):
        relations = grouped[product_id]
        source, _, source_id = product_id.partition(':')
        if source != 'danawa' or not re.fullmatch(r'[0-9]+', source_id):
            raise ServerCatalogError('SNAPSHOT_PRODUCT_SOURCE_UNSUPPORTED')
        latest = max(relations, key=lambda r: (r.get('observed_at') or '', r['image_id']))
        uuid = _id('product', product_id)
        status = {k: 'CONFIRMED' for k in ('width_mm', 'depth_mm', 'height_mm') if latest.get(k) is not None}
        url = latest.get('comparison_url')
        observed = _stamp(latest['observed_at']) if latest.get('observed_at') else at
        image_ids = []
        for order, row in enumerate(sorted(relations, key=lambda r: r['image_id'])):
            image_uuid = _id('product_image', row['image_id'])
            image_ids.append(image_uuid)
            product_images.append(dict(id=image_uuid, product_id=uuid, asset_id=assets[row['image_checksum']]['id'],
                display_order=order, source_code=source, source_product_id=source_id, image_variant='SNAPSHOT',
                source_url='local-seed://' + assets[row['image_checksum']]['object_key'], source_version=snapshot_dir.name,
                raw_document_id=hashlib.sha256(row['image_id'].encode()).hexdigest()[:24],
                raw_payload_hash=hashlib.sha256(canonical(row).encode()).hexdigest(), raw_collected_at=observed,
                linked_at=at, active=1, usage_review_json=approval, created_at=at, updated_at=at,
                image_relation_key=row['image_id'], gold_recommendation_approved=1, gold_review_snapshot_hash=None,
                source_evidence_json=dict(seed=SEED_VERSION, image_id=row['image_id'], metadata_source=row.get('metadata_source')),
                gold_snapshot_ref_json=reference))
        products.append(dict(id=uuid, product_key=product_id, name=latest['name'], category_id=categories[latest['category_code'] or UNKNOWN]['id'],
            source_code=source, source_product_id=source_id, brand=None, model_name=None,
            width_mm=latest.get('width_mm'), depth_mm=latest.get('depth_mm'), height_mm=latest.get('height_mm'),
            comparison_url=url, status='ACTIVE', dedup_status='SOURCE_IDENTITY_ONLY', created_at=at, updated_at=at,
            manufacturer=None, attributes_json=_attributes(latest), field_status_json=status, field_lineage_json={},
            source_refs_json=[dict(seed=SEED_VERSION, metadata_source=latest.get('metadata_source'))],
            price_krw=round(latest['price_krw']) if latest.get('price_krw') is not None else None,
            first_collected_at=observed, catalog_ready=1, recommendation_ready=1, comparison_link_ready=int(bool(url)),
            purchase_link_ready=0, quality_reason_codes=[], publication_status='LOCAL_SEED', publication_reason_codes=[],
            representative_image_id=image_ids[0], embedding_json=None, gold_snapshot_ref_json=reference))
        target = comparison_url(url, product_id) if url else None
        if target:
            links.append(dict(id=_id('link', product_id), product_id=uuid, link_observation_key=SEED_VERSION + ':comparison',
                gold_evaluation_key=SEED_VERSION, link_kind='COMPARISON', source_url=target, offer_key=None, usable=1,
                raw_document_id=None, evidence_json=dict(seed=SEED_VERSION, test_only=True,
                    expires_at=link_valid_until.isoformat()), gold_snapshot_ref_json=reference, created_at=at))

    embeddings = [dict(id=_id('embedding', assets[d]['id'] + ':' + embedding_ids[d]), asset_id=assets[d]['id'],
        image_checksum=d, model_version=model[0], preprocessing_version=model[1], dimension=model[2],
        vector_ref_json=dict(table=VECTOR_TABLE, path=delta_path, version=1, embedding_id=embedding_ids[d]),
        status='READY', created_at=at) for d in digests]
    publication = dict(plan_id=plan_id, id=_id('publication', plan_id), plan_hash=plan_id, status='COMPLETED',
        gold_versions_json=dict(seed=SEED_VERSION, test_only=True, snapshot=snapshot_dir.name),
        product_count=len(products), completed_at=at)
    return dict(plan_id=plan_id, at=at, delta_path=delta_path, vectors=vectors, mapping=mapping, model=model,
        tables=dict(categories=list(categories.values()), assets=list(assets.values()), products=products,
                    product_images=product_images, product_embeddings=embeddings, product_link_observations=links,
                    pipeline_publications=[publication]))


def vector_manifest(seeded, vectors_checksum, mapping_checksum):
    model, dimension = seeded['model'], seeded['model'][2]
    return dict(contract=VECTOR_CONTRACT, delta_path=seeded['delta_path'], delta_version=1, model_version=model[0],
        preprocessing_version=model[1], dimension=dimension, count=len(seeded['mapping']), vectors_file='vectors.npy',
        vectors_checksum=vectors_checksum, mapping_file='mapping.jsonl', mapping_checksum=mapping_checksum)


def index_row(seeded, manifest, scope):
    export_checksum = checksum(canonical(manifest).encode())
    model = seeded['model']
    return dict(id=uuid5(NAMESPACE_URL, CONTRACT + ':' + scope + ':' + export_checksum).hex, scope=scope,
        model_version=model[0], preprocessing_version=model[1], dimension=model[2],
        manifest_json=dict(contract=CONTRACT, vector_export_checksum=export_checksum, delta_path=manifest['delta_path'],
            delta_version=manifest['delta_version'], vectors_checksum=manifest['vectors_checksum'],
            mapping_checksum=manifest['mapping_checksum'], seed=SEED_VERSION, test_only=True),
        status='ACTIVE', activated_at=seeded['at'], created_at=seeded['at'])


def write_vector_export(seeded, output):
    """Write once; an existing export must be byte-identical, so reruns are idempotent."""
    output = Path(output).resolve()
    vectors_bytes = _npy_bytes(seeded['vectors'])
    mapping_bytes = ''.join(json.dumps(m, sort_keys=True) + '\n' for m in seeded['mapping']).encode()
    manifest = vector_manifest(seeded, checksum(vectors_bytes), checksum(mapping_bytes))
    if output.exists():
        files = {'vectors.npy': manifest['vectors_checksum'], 'mapping.jsonl': manifest['mapping_checksum']}
        if (read_json(output / 'manifest.json') != manifest
                or any(not (output / n).is_file() or checksum((output / n).read_bytes()) != d for n, d in files.items())):
            raise ServerCatalogError('VECTOR_EXPORT_ALREADY_DIFFERENT')
        return output / 'manifest.json', manifest
    output.mkdir(parents=True)
    (output / 'vectors.npy').write_bytes(vectors_bytes)
    (output / 'mapping.jsonl').write_bytes(mapping_bytes)
    write_json(output / 'manifest.json', manifest)
    return output / 'manifest.json', manifest


def _npy_bytes(matrix):
    from io import BytesIO
    stream = BytesIO()
    np.save(stream, np.ascontiguousarray(matrix, dtype=np.float32), allow_pickle=False)
    return stream.getvalue()


class MySQLSeedTarget:
    """Writes only to a same-host database whose name ends with ``_local``."""

    def __init__(self, config):
        db = config['mysql']
        if db.get('host') not in LOCAL_HOSTS or not db['database'].endswith('_local'):
            raise ServerCatalogError('SEED_TARGET_MUST_BE_LOCAL')
        self.options = mysql_options(db)

    def apply(self, tables, json_columns):
        import pymysql
        connection = pymysql.connect(**self.options)
        try:
            with connection.cursor() as cursor:
                cursor.execute('SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()')
                existing = {r['TABLE_NAME'] for r in cursor.fetchall()}
                if not existing:
                    for statement in _statements(SCHEMA_FILE.read_text(encoding='utf-8')):
                        cursor.execute(statement)  # DDL autocommits; only on an empty database.
                elif not set(TABLE_ORDER + FOREIGN_TABLES) <= existing:
                    raise ServerCatalogError('SEED_TARGET_SCHEMA_INCOMPLETE')
                for table in FOREIGN_TABLES:
                    cursor.execute(f'SELECT 1 FROM `{table}` LIMIT 1')
                    if cursor.fetchall():
                        raise ServerCatalogError('SEED_TARGET_HAS_NON_SEED_ROWS')
                # Every row about to be deleted must carry this seed's marker; never delete foreign data.
                for table, (sql, params) in ownership_checks().items():
                    cursor.execute(sql, params)
                    found = cursor.fetchall()
                    if table == 'categories':
                        found = [r for r in found if r['id'] != _id('category', r['code'])]
                    if found:
                        raise ServerCatalogError('SEED_TARGET_HAS_NON_SEED_ROWS')
                # Replace previous seed rows atomically; products<->product_images is a cycle.
                cursor.execute('UPDATE products SET representative_image_id=NULL')
                for table in TABLE_ORDER:
                    cursor.execute(f'DELETE FROM `{table}`')
                representatives = {}
                for table in reversed(TABLE_ORDER):
                    for row in tables[table]:
                        row = dict(row)
                        if table == 'products':
                            representatives[row['id']] = row.pop('representative_image_id')
                        columns = list(row)
                        values = [canonical(row[c]) if c in json_columns.get(table, ()) else row[c] for c in columns]
                        cursor.execute(f"INSERT INTO `{table}` ({','.join('`' + c + '`' for c in columns)}) "
                                       f"VALUES ({','.join(['%s'] * len(columns))})", values)
                for product_id, image_id in representatives.items():
                    cursor.execute('UPDATE products SET representative_image_id=%s WHERE id=%s', (image_id, product_id))
                counts = {}
                for table in TABLE_ORDER:
                    cursor.execute(f'SELECT COUNT(*) AS n FROM `{table}`')
                    counts[table] = cursor.fetchall()[0]['n']
            connection.commit()
            return counts
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()


def ownership_checks():
    """One query per replaced table that returns a row only when non-seed data exists."""
    def marker(column, path='$.seed'):
        return f"COALESCE(JSON_UNQUOTE(JSON_EXTRACT({column},'{path}')),'')<>%s"
    seed = (SEED_VERSION,)
    checks = {
        'pipeline_publications': (f'SELECT 1 FROM pipeline_publications WHERE {marker("gold_versions_json")} LIMIT 1', seed),
        'products': (f'SELECT 1 FROM products WHERE {marker("gold_snapshot_ref_json")} LIMIT 1', seed),
        'product_images': (f'SELECT 1 FROM product_images WHERE {marker("gold_snapshot_ref_json")} LIMIT 1', seed),
        'product_link_observations': (f'SELECT 1 FROM product_link_observations WHERE {marker("gold_snapshot_ref_json")} LIMIT 1', seed),
        'search_index_versions': (f'SELECT 1 FROM search_index_versions WHERE {marker("manifest_json")} LIMIT 1', seed),
        'assets': ("SELECT 1 FROM assets WHERE COALESCE(JSON_UNQUOTE(JSON_EXTRACT(usage_policy_json,'$.evidence_ref')),'') "
                   "NOT LIKE %s LIMIT 1", ('test-only://' + SEED_VERSION + '/%',)),
        'product_embeddings': ("SELECT 1 FROM product_embeddings WHERE COALESCE(JSON_UNQUOTE(JSON_EXTRACT(vector_ref_json,'$.path')),'') "
                               "NOT LIKE %s LIMIT 1", ('local-seed://%',)),
    }
    # Categories have no marker column: their ids must be the seed's deterministic ids for their codes.
    checks['categories'] = ('SELECT code, id FROM categories', ())
    return checks


def _statements(text):
    body = '\n'.join(line for line in text.splitlines() if not line.lstrip().startswith('--'))
    return [s.strip() for s in body.split(';') if s.strip()]


def json_columns():
    """JSON-typed columns, read from the generated schema so the writer never guesses."""
    result, table = {}, None
    for line in SCHEMA_FILE.read_text(encoding='utf-8').splitlines():
        found = re.match(r'CREATE TABLE `(\w+)`', line)
        if found:
            table = found.group(1)
        column = re.match(r'\s*`(\w+)` json ', line)
        if column and table:
            result.setdefault(table, set()).add(column.group(1))
    return result


def seed(config, snapshot_dir, vector_output, target=None, *, objects=None, link_days=30, now=None):
    """Use case: rows and vector export from one snapshot, then the ACTIVE index that binds them."""
    now = now or datetime.now(timezone.utc)
    seeded = build_seed(snapshot_dir, config, link_valid_until=now + timedelta(days=link_days))
    # Export reads originals from the configured store, not the snapshot: prove every asset is there first.
    store = objects or LocalObjects(config)
    for asset in seeded['tables']['assets']:
        store.original(dict(bucket=asset['bucket'], object_key=asset['object_key'], image_checksum=asset['checksum']))
    manifest_path, manifest = write_vector_export(seeded, vector_output)
    seeded['tables']['search_index_versions'] = [index_row(seeded, manifest, config['scope'])]
    counts = (target or MySQLSeedTarget(config)).apply(seeded['tables'], json_columns())
    return dict(status='SEEDED', plan_id=seeded['plan_id'], vectors=str(manifest_path), rows=counts, api_calls=0)


def main(argv=None):
    parser = argparse.ArgumentParser(description='파일 카탈로그 스냅샷을 로컬 *_local MySQL에 서비스 스키마로 채운다(시험 전용)')
    parser.add_argument('--config', type=Path, required=True)
    parser.add_argument('--snapshot', type=Path, required=True)
    parser.add_argument('--vector-output', type=Path, required=True)
    parser.add_argument('--link-days', type=int, default=30)
    args = parser.parse_args(argv)
    try:
        config = configuration(args.config)
        if not isinstance(config.get('objects'), dict) or not config['objects'].get('bucket'):
            raise ServerCatalogError('LOCAL_OBJECT_STORE_INVALID')
        print(canonical(seed(config, args.snapshot, args.vector_output, link_days=args.link_days)))
        return 0
    except Exception as exc:
        print(canonical(dict(status='FAILED', error_code=str(exc) if isinstance(exc, ServerCatalogError) else type(exc).__name__)))
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
