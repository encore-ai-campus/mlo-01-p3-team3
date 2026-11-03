"""Embedding/index batch: domain rules with plain rows, the use case with fake MySQL, store, model and writer."""
from contextlib import contextmanager
import hashlib
import json

import numpy as np
import pytest

from interior_recommender.catalog import index_batch as batch
from interior_recommender.catalog.server import DeltaVectors, ServerCatalogError, canonical

MODEL = ('open_clip:ViT-B-32/laion2b_s34b_b79k', 'exif-rgb-fit1024-openclip-default-l2-v1', 4)
URI = 'vector-store://test'
OK = dict(decision='APPROVED', scopes=['EMBEDDING', 'RECOMMENDATION'], evidence_ref='doc://approval')


def digest(n):
    return hashlib.sha256(f'image-{n}'.encode()).hexdigest()


def image(n, asset=None, **change):
    row = dict(image_uuid=f'{n:032x}', asset_id=asset or f'{100 + n:032x}', image_checksum=digest(n),
               product_status='ACTIVE', catalog_ready=1, image_active=1, asset_status='AVAILABLE',
               usage_review_json=OK, usage_policy_json=OK, gold_snapshot_ref_json={'plan_id': 'plan-1'},
               bucket='b', object_key=f'images/{digest(n)}.png')
    row.update(change)
    return row


def test_only_current_double_approved_available_links_are_embedded():
    rows = [image(1), image(2, usage_review_json=dict(OK, scopes=['RECOMMENDATION'])),
            image(3, usage_policy_json=dict(OK, decision='REJECTED')), image(4, image_active=0),
            image(5, asset_status='DELETED'), image(6, product_status='INACTIVE'),
            image(7, usage_review_json=dict(OK, evidence_ref=None)), image(8, asset=f'{101:032x}', image_checksum=digest(1))]
    assets, plans, skipped = batch.select_assets(rows)
    assert list(assets) == [f'{101:032x}'] and plans == {'plan-1'} and skipped == 6


def test_one_asset_with_two_checksums_is_refused():
    with pytest.raises(ServerCatalogError, match='ASSET_CHECKSUM_CONFLICT'):
        batch.select_assets([image(1), image(2, asset=f'{101:032x}')])


def test_first_build_embeds_everything_and_repoints_foreign_registry_rows():
    assets, _, _ = batch.select_assets([image(1), image(2)])
    seeded = dict(id='seed-row', asset_id=f'{102:032x}', image_checksum=digest(2), status='READY',
                  vector_ref_json=dict(table=batch.VECTOR_TABLE, path='local-seed://x', version=1,
                                       embedding_id=batch.embedding_id(digest(2), MODEL)))
    plan = batch.plan_build(assets, {seeded['asset_id']: seeded}, None, MODEL, URI, 1)
    assert (plan['version'], plan['embed'], plan['reused'], plan['up_to_date']) == (1, 2, 0, False)
    assert [r['asset_id'] for r in plan['inserts']] == [f'{101:032x}']
    assert plan['updates'] == [dict(id='seed-row', status='READY', vector_ref_json=dict(
        table=batch.VECTOR_TABLE, path=URI, version=1, embedding_id=batch.embedding_id(digest(2), MODEL)))]


def previous_of(plan, version=1):
    return dict(version=version, rows={e['vector_id']: dict(row=n, written_version=version)
                                       for n, e in enumerate(plan['entries'])})


def committed(plan):
    return {r['asset_id']: dict(r, id=r['id']) for r in plan['inserts']}


def test_rerun_with_nothing_new_is_up_to_date_and_new_images_only_add_vectors():
    assets, _, _ = batch.select_assets([image(1), image(2)])
    first = batch.plan_build(assets, {}, None, MODEL, URI, 1)
    again = batch.plan_build(assets, committed(first), previous_of(first), MODEL, URI, 2)
    assert again['up_to_date'] and again['version'] == 1 and not again['inserts'] and not again['updates']
    grown, _, _ = batch.select_assets([image(1), image(2), image(3)])
    plan = batch.plan_build(grown, committed(first), previous_of(first), MODEL, URI, 2)
    assert (plan['version'], plan['embed'], plan['reused']) == (2, 1, 2)
    assert [r['vector_ref_json']['version'] for r in plan['inserts']] == [2]  # old rows keep version 1
    shrunk, _, _ = batch.select_assets([image(1)])
    plan = batch.plan_build(shrunk, committed(first), previous_of(first), MODEL, URI, 2)
    assert not plan['up_to_date'] and plan['version'] == 2 and plan['embed'] == 0


def test_registry_checksum_conflict_and_empty_input_are_refused():
    assets, _, _ = batch.select_assets([image(1)])
    wrong = {f'{101:032x}': dict(id='x', asset_id=f'{101:032x}', image_checksum=digest(9), status='READY', vector_ref_json={})}
    with pytest.raises(ServerCatalogError, match='REGISTRY_CHECKSUM_CONFLICT'):
        batch.plan_build(assets, wrong, None, MODEL, URI, 1)
    with pytest.raises(ServerCatalogError, match='NO_APPROVED_EMBEDDING_IMAGES'):
        batch.plan_build({}, {}, None, MODEL, URI, 1)


def test_index_id_is_deterministic_for_one_export():
    manifest = batch.export_manifest(URI, 3, MODEL, 2, 'a' * 64, 'b' * 64)
    one, two = batch.index_record(manifest, 'PRODUCT_IMAGES', {'p2', 'p1'}), batch.index_record(manifest, 'PRODUCT_IMAGES', {'p1', 'p2'})
    assert one == two and one['manifest_json']['delta_version'] == 3 and one['manifest_json']['publication_plan_ids'] == ['p1', 'p2']


# ---------------------------------------------------------------- use case with fakes

class FakeSource:
    def __init__(self, state):
        self.state, self.config = state, state['config']

    def bootstrap_images(self):
        return iter(self.state['images'])

    def all(self, sql, params=()):
        if 'FROM product_embeddings' in sql:
            after = params[-1]
            return sorted([dict(r) for r in self.state['registry'].values() if r['id'] > after
                           and (r['model_version'], r['preprocessing_version'], r['dimension']) == tuple(params[:3])],
                          key=lambda r: r['id'])[:500]
        if 'FROM search_index_versions' in sql:
            return [dict(r) for r in self.state['indexes'].values() if r['status'] == 'ACTIVE']
        raise AssertionError(sql)

    def publication_complete(self, plan_id):
        return True


class FakeWriter:
    """Applies the commit to the fake state, like the real single transaction."""
    def __init__(self, state, fail=False):
        self.state, self.fail, self.calls = state, fail, 0

    def commit(self, scope, expected_active, inserts, updates, index):
        self.calls += 1
        if self.fail:
            raise ServerCatalogError('MYSQL_UNAVAILABLE')
        active = [i for i, r in self.state['indexes'].items() if r['status'] == 'ACTIVE']
        assert active == ([expected_active] if expected_active else [])
        for row in inserts:
            self.state['registry'][row['id']] = dict(row)
        for row in updates:
            self.state['registry'][row['id']].update(row)
        for r in self.state['indexes'].values():
            r['status'] = 'RETIRED' if r['status'] == 'ACTIVE' else r['status']
        self.state['indexes'][index['id']] = dict(index, status='ACTIVE')


class FakeObjects:
    def __init__(self):
        self.reads = []

    def original(self, row):
        self.reads.append(row['image_checksum'])
        return row['image_checksum'].encode()


class FakeModel:
    def __init__(self):
        self.batches, self.closed = [], False

    def embed_batch(self, blobs):
        self.batches.append(len(blobs))
        return np.array([[int(b[:2], 16) + 1, 1, 0, 0] for b in blobs], dtype=np.float32)

    def close(self):
        self.closed = True


def environment(tmp_path, n=3):
    config = dict(embedding_model=MODEL[0], preprocessing_version=MODEL[1], dimension=MODEL[2], scope='PRODUCT_IMAGES',
                  vector_store=dict(root=str(tmp_path / 'store'), uri=URI), mysql=dict(database='pj3_products_local'))
    state = dict(config=config, images=[image(i) for i in range(1, n + 1)], registry={}, indexes={})

    @contextmanager
    def factory(_config):
        yield FakeSource(state)
    return config, state, factory


def go(config, state, factory, *, model=None, writer=None, **kw):
    return batch.run(config, adapter=model or FakeModel(), objects=FakeObjects(), writer=writer or FakeWriter(state),
                     source_factory=factory, progress=lambda _: None, **kw)


def test_batch_activates_an_export_that_the_reader_accepts(tmp_path):
    config, state, factory = environment(tmp_path)
    model = FakeModel()
    result = go(config, state, factory, model=model, batch_size=2)
    assert result['status'] == 'ACTIVATED' and result['embed'] == 3 and model.batches == [2, 1] and model.closed
    export = DeltaVectors(result['vectors_manifest'], config)
    for row in state['registry'].values():
        ref = row['vector_ref_json']
        vector = export.vector(dict(embedding_id=ref['embedding_id'], image_checksum=row['image_checksum'],
                                    vector_ref_json=ref))
        assert np.isclose(np.linalg.norm(vector), 1)
    active = [r for r in state['indexes'].values() if r['status'] == 'ACTIVE']
    assert len(active) == 1 and active[0]['manifest_json']['vector_export_checksum'] == batch.checksum(canonical(export.manifest).encode())


def test_rerun_is_up_to_date_and_growth_reuses_old_vectors(tmp_path):
    config, state, factory = environment(tmp_path, n=2)
    first = go(config, state, factory)
    assert go(config, state, factory)['status'] == 'UP_TO_DATE'
    state['images'].append(image(3))
    model, objects = FakeModel(), FakeObjects()
    second = batch.run(config, adapter=model, objects=objects, writer=FakeWriter(state), source_factory=factory,
                       progress=lambda _: None)
    assert (second['version'], second['embed'], second['reused']) == (2, 1, 2) and objects.reads == [digest(3)]
    old, new = DeltaVectors(first['vectors_manifest'], config), DeltaVectors(second['vectors_manifest'], config)
    for key, meta in old.rows.items():
        assert np.array_equal(old.vectors[meta['row']], new.vectors[new.rows[key]['row']])
        assert new.rows[key]['written_version'] == 1
    for row in state['registry'].values():  # Every registered row resolves in the newest export.
        new.vector(dict(embedding_id=row['vector_ref_json']['embedding_id'], image_checksum=row['image_checksum'],
                        vector_ref_json=row['vector_ref_json']))
    assert sum(r['status'] == 'ACTIVE' for r in state['indexes'].values()) == 1


def test_failed_commit_leaves_index_untouched_and_resume_reuses_written_files(tmp_path):
    config, state, factory = environment(tmp_path)
    with pytest.raises(ServerCatalogError, match='MYSQL_UNAVAILABLE'):
        go(config, state, factory, writer=FakeWriter(state, fail=True))
    assert not state['registry'] and not state['indexes']
    model = FakeModel()
    result = go(config, state, factory, model=model)
    assert result['status'] == 'ACTIVATED' and model.batches == []  # vectors came from the written version


def test_dry_run_writes_nothing(tmp_path):
    config, state, factory = environment(tmp_path)
    writer = FakeWriter(state)
    result = go(config, state, factory, writer=writer, dry_run=True)
    assert result['status'] == 'PLAN_ONLY' and writer.calls == 0 and not (tmp_path / 'store').exists()


def test_changed_active_export_is_refused(tmp_path):
    config, state, factory = environment(tmp_path, n=1)
    result = go(config, state, factory)
    path = tmp_path / 'store' / 'v000001' / 'manifest.json'
    manifest = json.loads(path.read_text(encoding='utf-8'))
    assert result['status'] == 'ACTIVATED'
    manifest['delta_path'] = 'elsewhere'
    path.write_text(json.dumps(manifest), encoding='utf-8')
    state['images'].append(image(2))
    with pytest.raises(ServerCatalogError, match='ACTIVE_VECTOR_EXPORT_MISSING_OR_CHANGED'):
        go(config, state, factory)


def test_reader_rejects_a_reference_to_a_version_the_row_was_not_written_at(tmp_path):
    config, state, factory = environment(tmp_path, n=1)
    result = go(config, state, factory)
    export = DeltaVectors(result['vectors_manifest'], config)
    row = next(iter(state['registry'].values()))
    ref = dict(row['vector_ref_json'], version=2)
    with pytest.raises(ServerCatalogError, match='VECTOR_REFERENCE_MISMATCH'):
        export.vector(dict(embedding_id=ref['embedding_id'], image_checksum=row['image_checksum'], vector_ref_json=ref))


def test_abandoned_version_that_no_longer_matches_gets_a_new_version(tmp_path):
    config, state, factory = environment(tmp_path, n=2)
    with pytest.raises(ServerCatalogError):
        go(config, state, factory, writer=FakeWriter(state, fail=True))
    state['images'].append(image(3))  # approvals changed before the retry
    result = go(config, state, factory)
    assert result['status'] == 'ACTIVATED' and result['version'] == 2 and not result['resumed']
    assert (tmp_path / 'store' / 'v000001').is_dir()  # the abandoned export is kept, not reused


def test_model_change_on_the_same_store_allocates_the_next_version(tmp_path):
    config, state, factory = environment(tmp_path, n=1)
    go(config, state, factory)
    other = dict(config, preprocessing_version='other-preprocessing-v2')
    result = batch.run(other, adapter=FakeModel(), objects=FakeObjects(), writer=FakeWriter(state),
                       source_factory=factory, progress=lambda _: None)
    assert result['status'] == 'ACTIVATED' and result['version'] == 2 and result['embed'] == 1


class ZeroModel(FakeModel):
    def embed_batch(self, blobs):
        return np.zeros((len(blobs), 4), dtype=np.float32)


def test_zero_vectors_are_refused_before_any_write(tmp_path):
    config, state, factory = environment(tmp_path, n=1)
    writer = FakeWriter(state)
    with pytest.raises(ServerCatalogError, match='EMBEDDING_OUTPUT_INVALID'):
        go(config, state, factory, model=ZeroModel(), writer=writer)
    assert writer.calls == 0 and not (tmp_path / 'store' / 'v000001').exists()


def test_registration_plan_keeps_the_version_each_vector_was_written_at(tmp_path):
    from interior_recommender.catalog.server import registration_plan
    config, state, factory = environment(tmp_path, n=1)
    go(config, state, factory)
    state['images'].append(image(2))
    result = go(config, state, factory)
    plan = registration_plan(FakeSource(state), DeltaVectors(result['vectors_manifest'], config))
    versions = {r['image_checksum']: r['vector_ref_json']['version'] for r in plan['product_embeddings']}
    assert versions == {digest(1): 1, digest(2): 2}


def test_resume_requires_the_same_write_versions_not_only_the_same_vectors(tmp_path):
    config, state, factory = environment(tmp_path, n=1)
    go(config, state, factory)
    state['images'].append(image(2))
    with pytest.raises(ServerCatalogError):
        go(config, state, factory, writer=FakeWriter(state, fail=True))
    mapping = tmp_path / 'store' / 'v000002' / 'mapping.jsonl'
    rows = [json.loads(line) for line in mapping.read_text(encoding='utf-8').splitlines()]
    tampered = ''.join(json.dumps(dict(r, written_version=2), sort_keys=True) + chr(10) for r in rows).encode()
    manifest_path = mapping.with_name('manifest.json')
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    mapping.write_bytes(tampered)
    manifest_path.write_text(json.dumps(dict(manifest, mapping_checksum=batch.checksum(tampered))), encoding='utf-8')
    result = go(config, state, factory)
    assert not result['resumed'] and result['version'] == 3
