"""Local MySQL path: TLS exemption only on this host, folder object store, snapshot seed rows."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from interior_recommender.assets import checksum, write_json
from interior_recommender.catalog import local_seed, server
from interior_recommender.catalog.server import (CONTRACT, DeltaVectors, LocalObjects, ServerCatalogError,
                                                 canonical, configuration, eligible, mysql_ca, mysql_options, object_store)
from interior_recommender.tests.test_pipeline import image_bytes

MODEL = dict(embedding_model='test-model', preprocessing_version='test-pre', dimension=128)


def config_file(tmp_path, **mysql):
    db = dict(host='127.0.0.1', port=3306, database='pj3_products_local', user='u', password='p', ssl_ca=None)
    db.update(mysql)
    path = tmp_path / 'cfg.json'
    path.write_text(json.dumps(dict(contract=CONTRACT, scope='PRODUCT_IMAGES', mysql=db, **MODEL)), encoding='utf-8')
    return path


@pytest.mark.parametrize('host', ['127.0.0.1', 'localhost', '::1'])
def test_local_host_may_skip_tls(tmp_path, host):
    cfg = configuration(config_file(tmp_path, host=host))
    assert mysql_ca(cfg['mysql']) is None
    assert 'ssl_ca' not in mysql_options(cfg['mysql'])


def test_remote_host_without_tls_is_refused(tmp_path):
    with pytest.raises(ServerCatalogError, match='MYSQL_TLS_CONFIG_REQUIRED'):
        configuration(config_file(tmp_path, host='192.168.0.131'))
    with pytest.raises(ServerCatalogError, match='MYSQL_TLS_CONFIG_REQUIRED'):
        configuration(config_file(tmp_path, host='192.168.0.131', ssl_ca=str(tmp_path / 'missing.pem')))


def test_connect_refuses_plain_tcp_to_remote_host_before_connecting(monkeypatch):
    import pymysql
    from unittest.mock import MagicMock
    monkeypatch.setattr(pymysql, 'connect', MagicMock())
    with pytest.raises(ServerCatalogError, match='MYSQL_TLS_CONFIG_REQUIRED'):
        with server.connect({'mysql': dict(host='192.168.0.131', user='u', password='p', database='d', ssl_ca=None)}):
            pass
    pymysql.connect.assert_not_called()


def test_remote_host_with_ca_keeps_verified_tls(tmp_path):
    ca = tmp_path / 'ca.pem'
    ca.write_text('x')
    cfg = configuration(config_file(tmp_path, host='192.168.0.131', ssl_ca=str(ca)))
    options = mysql_options(cfg['mysql'])
    assert options['ssl_ca'] == str(ca) and options['ssl_verify_cert'] and options['ssl_verify_identity']


def local_store(tmp_path, raw):
    digest = checksum(raw)
    (tmp_path / 'images').mkdir(exist_ok=True)
    (tmp_path / 'images' / f'{digest}.png').write_bytes(raw)
    store = LocalObjects(dict(objects=dict(kind='local', bucket='b', root=str(tmp_path))))
    return store, dict(bucket='b', object_key=f'images/{digest}.png', image_checksum=digest)


def test_local_objects_return_verified_bytes(tmp_path):
    raw = image_bytes()
    store, row = local_store(tmp_path, raw)
    assert store.original(row) == raw
    assert store.image(row).startswith(b'\x89PNG')


@pytest.mark.parametrize('change, code', [
    (dict(bucket='other'), 'IMAGE_OBJECT_IDENTITY_INVALID'),
    (dict(object_key='../escape.png'), 'IMAGE_OBJECT_IDENTITY_INVALID'),
    (dict(object_key='images/' + 'a' * 64 + '.png'), 'IMAGE_OBJECT_MISSING'),
    (dict(image_checksum='b' * 64), 'IMAGE_CHECKSUM_MISMATCH'),
])
def test_local_objects_refuse_identity_or_content_mismatch(tmp_path, change, code):
    store, row = local_store(tmp_path, image_bytes())
    if 'image_checksum' in change:
        # Same file under the expected key, but MySQL claims different content.
        (tmp_path / 'images' / f"{change['image_checksum']}.png").write_bytes(image_bytes())
        row = dict(row, object_key=f"images/{change['image_checksum']}.png")
    with pytest.raises(ServerCatalogError, match=code):
        store.original({**row, **change})


def test_object_store_selects_garage_by_default(monkeypatch, tmp_path):
    monkeypatch.setattr(server, 'Garage', lambda config: 'garage')
    assert object_store({}) == 'garage'
    assert isinstance(object_store(dict(objects=dict(kind='local', bucket='b', root=str(tmp_path)))), LocalObjects)
    with pytest.raises(ServerCatalogError, match='OBJECT_STORE_KIND_UNSUPPORTED'):
        object_store(dict(objects=dict(kind='s3')))


@pytest.fixture
def snapshot(tmp_path):
    """Two products sharing one image, plus one UNKNOWN product, like snapshot-v43."""
    root = tmp_path / 'snap'
    (root / 'images').mkdir(parents=True)
    from PIL import Image
    import io
    files = []
    for color in ('white', 'black'):
        stream = io.BytesIO()
        Image.new('RGB', (8, 6), color).save(stream, 'PNG')
        raw = stream.getvalue()
        name = checksum(raw + b'original') + '.png'  # File name is the original sha, content sha differs.
        (root / 'images' / name).write_bytes(raw)
        files.append(('images/' + name, checksum(raw)))
    vector = lambda n: np.eye(1, 128, n, dtype=np.float32)[0]
    rows = [
        dict(product_id='danawa:1', name='흰 의자', category_code='CHAIR', price_krw=1000.0, width_mm=500.0, depth_mm=None,
             height_mm=None, color='white', material=None, shape=None, comparison_url='https://prod.danawa.com/info/?pcode=1',
             observed_at='2026-10-15T00:00:00+00:00', image_id='danawa:1:a', image=files[0][0], image_checksum=files[0][1]),
        dict(product_id='danawa:2', name='흰 의자 2', category_code='CHAIR', price_krw=None, width_mm=None, depth_mm=None,
             height_mm=None, color=None, material=None, shape=None, comparison_url=None,
             observed_at='2026-10-15T00:00:00+00:00', image_id='danawa:2:a', image=files[0][0], image_checksum=files[0][1]),
        dict(product_id='danawa:3', name='미분류', category_code=None, price_krw=None, width_mm=None, depth_mm=None,
             height_mm=None, color=None, material=None, shape=None, comparison_url='https://prod.danawa.com/info/?pcode=3',
             observed_at='2026-10-15T00:00:00+00:00', image_id='danawa:3:b', image=files[1][0], image_checksum=files[1][1]),
    ]
    matrix = np.stack([vector(0), vector(0), vector(1)])
    np.save(root / 'vectors.npy', matrix)
    write_json(root / 'products.json', dict(**MODEL, vectors_file='vectors.npy',
               vectors_checksum=checksum((root / 'vectors.npy').read_bytes()), products=rows))
    write_json(root / 'manifest.json', dict(created_at='2026-10-19T00:00:00+00:00'))
    cfg = dict(MODEL, scope='PRODUCT_IMAGES', objects=dict(kind='local', bucket='local-b', root=str(root)))
    return SimpleNamespace(root=root, cfg=cfg, rows=rows)


def built(snapshot, **kw):
    return local_seed.build_seed(snapshot.root, snapshot.cfg,
                                 link_valid_until=kw.get('until', datetime.now(timezone.utc) + timedelta(days=1)))


def test_seed_rows_follow_snapshot_relations(snapshot):
    seeded = built(snapshot)
    t = seeded['tables']
    assert (len(t['products']), len(t['product_images']), len(t['assets']), len(t['product_embeddings'])) == (3, 3, 2, 2)
    unknown = next(c for c in t['categories'] if c['code'] == 'UNKNOWN')
    assert unknown['recognition_enabled'] == 0 and all(c['recognition_enabled'] for c in t['categories'] if c is not unknown)
    first = next(p for p in t['products'] if p['product_key'] == 'danawa:1')
    assert first['attributes_json'][0]['codes'] == ['white'] and first['field_status_json'] == {'width_mm': 'CONFIRMED'}
    assert {p['product_key'] for p in t['products'] if p['comparison_link_ready']} == {'danawa:1', 'danawa:3'}
    assert len(t['product_link_observations']) == 2
    assert all(r['usage_review_json']['evidence_ref'].startswith('test-only://') for r in t['product_images'])


def test_seed_is_deterministic(snapshot):
    until = datetime(2030, 1, 1, tzinfo=timezone.utc)
    a, b = built(snapshot, until=until), built(snapshot, until=until)
    assert canonical(a['tables']) == canonical(b['tables']) and a['plan_id'] == b['plan_id']
    assert np.array_equal(a['vectors'], b['vectors'])


def test_seed_refuses_relabelling_vectors(snapshot):
    snapshot.cfg['embedding_model'] = 'other-model'
    with pytest.raises(ServerCatalogError, match='SNAPSHOT_EMBEDDING_CONTRACT_MISMATCH'):
        built(snapshot)


def test_seed_refuses_conflicting_vectors_for_one_image(snapshot):
    matrix = np.load(snapshot.root / 'vectors.npy')
    matrix[1] = np.eye(1, 128, 5, dtype=np.float32)[0]
    np.save(snapshot.root / 'vectors.npy', matrix)
    data = json.loads((snapshot.root / 'products.json').read_text(encoding='utf-8'))
    data['vectors_checksum'] = checksum((snapshot.root / 'vectors.npy').read_bytes())
    write_json(snapshot.root / 'products.json', data)
    with pytest.raises(ServerCatalogError, match='SNAPSHOT_VECTOR_CONFLICT'):
        built(snapshot)


def test_seed_rows_satisfy_the_server_reader_contract(snapshot, tmp_path):
    """Rows joined as MySQLSource.rows() would return them pass eligible() and DeltaVectors."""
    seeded = built(snapshot)
    path, manifest = local_seed.write_vector_export(seeded, tmp_path / 'export')
    assert local_seed.write_vector_export(seeded, tmp_path / 'export')[1] == manifest  # rerun is a no-op
    index = local_seed.index_row(seeded, manifest, 'PRODUCT_IMAGES')
    assert index['manifest_json']['vector_export_checksum'] == checksum(canonical(manifest).encode())
    vectors = DeltaVectors(path, snapshot.cfg)
    t = seeded['tables']
    by_id = lambda name: {r['id']: r for r in t[name]}
    products, assets, categories = by_id('products'), by_id('assets'), by_id('categories')
    embedding = {e['asset_id']: e for e in t['product_embeddings']}
    store = LocalObjects(snapshot.cfg)
    ready = 0
    for image in t['product_images']:
        p, a = products[image['product_id']], assets[image['asset_id']]
        c, e = categories[p['category_id']], embedding[image['asset_id']]
        row = dict(product_status=p['status'], catalog_ready=p['catalog_ready'], recommendation_ready=p['recommendation_ready'],
                   category_active=c['active'], recognition_enabled=c['recognition_enabled'], image_active=image['active'],
                   gold_recommendation_approved=image['gold_recommendation_approved'], asset_status=a['status'],
                   embedding_status=e['status'], image_checksum=a['checksum'], embedding_checksum=e['image_checksum'],
                   usage_review_json=image['usage_review_json'], usage_policy_json=a['usage_policy_json'],
                   bucket=a['bucket'], object_key=a['object_key'],
                   embedding_id=e['vector_ref_json']['embedding_id'], vector_ref_json=e['vector_ref_json'])
        assert store.original(row)  # Local object key and checksum agree with the asset row.
        assert np.isclose(np.linalg.norm(vectors.vector(row)), 1)
        ready += eligible(row)
    assert ready == 2  # UNKNOWN is excluded by recognition_enabled=0.


def test_seed_target_must_be_local_database():
    with pytest.raises(ServerCatalogError, match='SEED_TARGET_MUST_BE_LOCAL'):
        local_seed.MySQLSeedTarget(dict(mysql=dict(host='192.168.0.131', database='pj3_products_local')))
    with pytest.raises(ServerCatalogError, match='SEED_TARGET_MUST_BE_LOCAL'):
        local_seed.MySQLSeedTarget(dict(mysql=dict(host='127.0.0.1', database='pj3_products')))


def test_seed_use_case_writes_export_then_rows(snapshot, tmp_path):
    captured = {}
    class FakeTarget:
        def apply(self, tables, json_columns):
            captured.update(tables=tables, json_columns=json_columns)
            return {k: len(v) for k, v in tables.items()}
    result = local_seed.seed(snapshot.cfg, snapshot.root, tmp_path / 'export', FakeTarget())
    assert result['status'] == 'SEEDED' and result['api_calls'] == 0
    assert captured['tables']['search_index_versions'][0]['status'] == 'ACTIVE'
    assert 'usage_review_json' in captured['json_columns']['product_images']
    assert (tmp_path / 'export' / 'manifest.json').is_file()


def test_seed_fails_before_writing_when_object_store_lacks_images(snapshot, tmp_path):
    empty = tmp_path / 'empty-store'
    empty.mkdir()
    snapshot.cfg['objects'] = dict(kind='local', bucket='local-b', root=str(empty))
    class NoWrite:
        def apply(self, *args):
            raise AssertionError('must not write')
    with pytest.raises(ServerCatalogError, match='IMAGE_OBJECT_MISSING'):
        local_seed.seed(snapshot.cfg, snapshot.root, tmp_path / 'export', NoWrite())
    assert not (tmp_path / 'export').exists()


def test_every_replaced_table_has_an_ownership_check():
    assert set(local_seed.ownership_checks()) == set(local_seed.TABLE_ORDER)


def test_existing_vector_export_with_tampered_file_is_refused(snapshot, tmp_path):
    seeded = built(snapshot)
    local_seed.write_vector_export(seeded, tmp_path / 'export')
    (tmp_path / 'export' / 'mapping.jsonl').write_text('{}\n', encoding='utf-8')
    with pytest.raises(ServerCatalogError, match='VECTOR_EXPORT_ALREADY_DIFFERENT'):
        local_seed.write_vector_export(seeded, tmp_path / 'export')
