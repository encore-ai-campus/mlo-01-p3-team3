"""Image usage policy job (adapters/image_usage.py) against a fake MySQL that answers its statements."""
import contextlib
import io
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from pipeline_v2.adapters import image_usage
from pipeline_v2.domain.contracts import canonical, Invalid
from pipeline_v2.interfaces import image_usage_cli

EVIDENCE = 'docs/design/14-product-image-usage.md@2a5939d#결정'
ASSET_FIRST = canonical(image_usage.ASSET_PLACEHOLDER)
IMAGE_FIRST = canonical(image_usage.IMAGE_PLACEHOLDER)
STAMP = '2026-10-30T22:00:00.000'


def value(**fields):
    return canonical(fields)


class FakeDB:
    def __init__(self):
        self.products, self.assets, self.images = {}, {}, {}
        self.transactions, self.statements = 0, []
        self.before_update = self.before_lock = None
        self.open_transaction = False

    def product(self, pid, source='danawa'):
        self.products[pid] = dict(id=pid, source_code=source)

    def asset(self, aid, policy=ASSET_FIRST, kind='PRODUCT_IMAGE'):
        self.assets[aid] = dict(id=aid, kind=kind, usage_policy_json=policy, updated_at=STAMP)

    def image(self, iid, pid, aid, review=IMAGE_FIRST, source=None):
        # A link carries its own source; by default the product's.
        self.images[iid] = dict(id=iid, product_id=pid, asset_id=aid, usage_review_json=review, updated_at=STAMP,
                                source_code=source or self.products[pid]['source_code'])

    def all(self, sql, args=()):
        self.statements.append(sql)
        if sql.startswith('SELECT pi.id'):
            return [dict(id=i['id'], asset_id=i['asset_id'], review=i['usage_review_json']) for i in self.images.values()
                    if i['source_code'] == args[0]]
        if 'FOR UPDATE' in sql:
            assert self.open_transaction, 'locks are taken inside the write transaction'
            if self.before_lock:
                self.before_lock()
        if 'FROM assets' in sql:
            kind, *ids = args
            return [dict(id=a['id'], policy=a['usage_policy_json']) for a in self.assets.values()
                    if a['kind'] == kind and a['id'] in ids]
        if sql.startswith('SELECT id, asset_id'):
            return [dict(id=i['id'], asset_id=i['asset_id'], review=i['usage_review_json']) for i in self.images.values()
                    if i['asset_id'] in args]
        raise AssertionError(sql)

    def execute(self, sql, args=()):
        self.statements.append(sql)
        match = re.match(r'UPDATE (\w+) SET (\w+) = CAST\(%s AS JSON\) WHERE (\w+) = CAST\(%s AS JSON\) AND id IN', sql)
        assert match and match.group(2) == match.group(3), sql
        if self.before_update:
            self.before_update()
        rows = dict(assets=self.assets, product_images=self.images)[match.group(1)]
        new, current, *ids = args
        changed = 0
        for row_id in ids:
            row = rows[row_id]
            if json.loads(row[match.group(2)]) == json.loads(current):
                row[match.group(2)] = new
                changed += 1
        return changed

    @contextlib.contextmanager
    def transaction(self):
        self.transactions += 1
        self.open_transaction = True
        try:
            yield self
        finally:
            self.open_transaction = False


class ImageUsageTests(unittest.TestCase):
    def setUp(self):
        self.db = FakeDB()
        self.target = image_usage.decision(EVIDENCE)

    def test_publication_first_values_get_the_bulk_decision_and_nothing_else_changes(self):
        db = self.db
        db.product('p1'); db.asset('a1'); db.asset('a2')
        db.image('i1', 'p1', 'a1'); db.image('i2', 'p1', 'a2')
        report = image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual((report['assets_written'], report['images_written']), (2, 2))
        for row in [*db.assets.values(), *db.images.values()]:
            column = 'usage_policy_json' if row['id'].startswith('a') else 'usage_review_json'
            self.assertEqual(json.loads(row[column]), self.target)
            self.assertEqual(row['updated_at'], STAMP)  # the readback proof still covers it
        self.assertEqual(self.target['scopes'], ['RECOMMENDATION', 'EMBEDDING'])
        self.assertNotIn('GENERATION_REFERENCE', self.target['scopes'])
        # A second run finds everything current and writes nothing.
        again = image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual((again['assets_current'], again['images_current'], again['assets_written'], again['images_written']),
                         (2, 2, 0, 0))

    def test_operator_decisions_and_withdrawals_are_kept(self):
        db = self.db
        operator = value(review_mode='OPERATOR', decision='APPROVED', scopes=['RECOMMENDATION'], evidence_ref='x')
        rejected = value(review_mode='BULK_POLICY', decision='REJECTED', evidence_ref='x')
        db.product('p1')
        db.asset('a1', policy=operator); db.image('i1', 'p1', 'a1', review=operator)
        db.asset('a2'); db.image('i2', 'p1', 'a2', review=rejected)
        report = image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual(db.assets['a1']['usage_policy_json'], operator)
        self.assertEqual(db.images['i1']['usage_review_json'], operator)
        self.assertEqual(db.images['i2']['usage_review_json'], rejected)
        # a2 has a rejected link: the asset itself is not approved either.
        self.assertEqual(db.assets['a2']['usage_policy_json'], ASSET_FIRST)
        self.assertEqual((report['assets_written'], report['images_written'], report['blocked_assets']), (0, 0, 1))

    def test_a_revocation_is_inherited_by_a_new_source_version_link(self):
        db = self.db
        revoked = value(review_mode='OPERATOR', decision='REVOKED', evidence_ref='ops#1')
        db.product('p1'); db.asset('a1')
        db.image('old', 'p1', 'a1', review=revoked)
        db.image('new', 'p1', 'a1')  # the next crawl's link of the same photo
        db.asset('a2', policy=revoked); db.image('other', 'p1', 'a2')
        image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual(db.images['new']['usage_review_json'], IMAGE_FIRST)
        self.assertEqual(db.assets['a1']['usage_policy_json'], ASSET_FIRST)
        self.assertEqual(db.images['other']['usage_review_json'], IMAGE_FIRST)
        self.assertEqual(db.assets['a2']['usage_policy_json'], revoked)

    def test_an_earlier_bulk_approval_moves_to_the_current_decision(self):
        db = self.db
        earlier = canonical(dict(self.target, evidence_ref='docs/design/14-product-image-usage.md@old#결정',
                                 policy_version='product-image-usage-old'))
        db.product('p1'); db.asset('a1', policy=earlier); db.image('i1', 'p1', 'a1', review=earlier)
        image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual(json.loads(db.assets['a1']['usage_policy_json']), self.target)
        self.assertEqual(json.loads(db.images['i1']['usage_review_json']), self.target)

    def test_a_withdrawal_takes_back_earlier_bulk_approvals_of_the_photo(self):
        db = self.db
        bulk = canonical(self.target)
        revoked = value(review_mode='OPERATOR', decision='REVOKED', evidence_ref='ops#3')
        db.product('p1'); db.asset('a1', policy=bulk)
        db.image('old', 'p1', 'a1', review=bulk); db.image('new', 'p1', 'a1', review=revoked)
        report = image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual(db.assets['a1']['usage_policy_json'], ASSET_FIRST)
        self.assertEqual(db.images['old']['usage_review_json'], IMAGE_FIRST)
        self.assertEqual(db.images['new']['usage_review_json'], revoked)
        self.assertEqual((report['assets_withdrawn'], report['images_withdrawn']), (1, 1))
        # Once the operator lifts the withdrawal, the next run approves again.
        db.images['new']['usage_review_json'] = value(review_mode='OPERATOR', decision='APPROVED',
                                                      scopes=['RECOMMENDATION'], evidence_ref='ops#4')
        image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual(json.loads(db.images['old']['usage_review_json']), self.target)
        self.assertEqual(json.loads(db.assets['a1']['usage_policy_json']), self.target)

    def test_a_withdrawal_committed_after_the_scan_stops_the_photo_s_other_links(self):
        db = self.db
        db.product('p1'); db.asset('a1')
        db.image('i1', 'p1', 'a1'); db.image('i2', 'p1', 'a1')
        revoked = value(review_mode='OPERATOR', decision='REVOKED', evidence_ref='ops#5')

        def operator():  # commits between the pre-scan and this job's locks
            db.images['i1']['usage_review_json'] = revoked
            db.before_lock = None
        db.before_lock = operator
        report = image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual(report['images_to_approve'], 2)
        self.assertEqual(db.images['i1']['usage_review_json'], revoked)
        self.assertEqual(db.images['i2']['usage_review_json'], IMAGE_FIRST)
        self.assertEqual(db.assets['a1']['usage_policy_json'], ASSET_FIRST)
        self.assertEqual((report['assets_written'], report['images_written']), (0, 0))

    def test_a_withdrawal_on_another_source_s_link_also_counts(self):
        db = self.db
        db.product('p1'); db.product('x1', source='other'); db.asset('a1')
        db.image('i1', 'p1', 'a1')
        db.image('x', 'x1', 'a1', review=value(review_mode='OPERATOR', decision='REJECTED', evidence_ref='ops#6'))
        image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual(db.images['i1']['usage_review_json'], IMAGE_FIRST)
        self.assertEqual(db.assets['a1']['usage_policy_json'], ASSET_FIRST)

    def test_an_approved_photo_withdrawn_on_another_source_s_link_is_taken_back(self):
        db = self.db
        bulk = canonical(self.target)
        db.product('p1'); db.product('x1', source='other'); db.asset('a1', policy=bulk)
        db.image('i1', 'p1', 'a1', review=bulk)
        db.image('x', 'x1', 'a1', review=value(review_mode='OPERATOR', decision='REVOKED', evidence_ref='ops#7'))
        report = image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual((db.assets['a1']['usage_policy_json'], db.images['i1']['usage_review_json']), (ASSET_FIRST, IMAGE_FIRST))
        self.assertEqual(report['product_images'], 1)  # the other source's link is read, never written

    def test_a_value_an_operator_writes_meanwhile_stands(self):
        db = self.db
        db.product('p1'); db.asset('a1'); db.image('i1', 'p1', 'a1')
        revoked = value(review_mode='OPERATOR', decision='REVOKED', evidence_ref='ops#2')

        def operator():
            db.images['i1']['usage_review_json'] = revoked
            db.before_update = None
        db.before_update = operator
        report = image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual(db.images['i1']['usage_review_json'], revoked)
        self.assertEqual(report['images_to_approve'] - report['images_written'], 1)

    def test_without_apply_nothing_is_written(self):
        db = self.db
        db.product('p1'); db.asset('a1'); db.image('i1', 'p1', 'a1')
        report = image_usage.run(db, EVIDENCE)
        self.assertEqual((report['assets_to_approve'], report['images_to_approve'], report['applied']), (1, 1, False))
        self.assertFalse(any(s.startswith('UPDATE') for s in db.statements))
        self.assertEqual(db.images['i1']['usage_review_json'], IMAGE_FIRST)

    def test_only_the_source_s_product_images_are_touched(self):
        db = self.db
        db.product('p1', source='other'); db.asset('a1'); db.image('i1', 'p1', 'a1')
        db.product('p2'); db.asset('g1', kind='GENERATED'); db.image('i2', 'p2', 'g1')
        report = image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual((report['assets'], report['product_images'], report['assets_written'], report['images_written']),
                         (0, 0, 0, 0))
        self.assertEqual(db.assets['a1']['usage_policy_json'], ASSET_FIRST)

    def test_updates_go_in_small_transactions(self):
        db = self.db
        db.product('p1')
        for n in range(image_usage.BATCH + 3):
            db.asset('a%04d' % n); db.image('i%04d' % n, 'p1', 'a%04d' % n)
        report = image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual((report['assets_written'], report['images_written']), (image_usage.BATCH + 3,) * 2)
        self.assertEqual(db.transactions, 2)  # one per BATCH assets, with their links

    def test_another_source_s_link_on_a_danawa_product_is_not_approved(self):
        db = self.db
        db.product('p1'); db.asset('a1'); db.asset('a2')
        db.image('i1', 'p1', 'a1'); db.image('i2', 'p1', 'a2', source='other')
        image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual(json.loads(db.images['i1']['usage_review_json']), self.target)
        self.assertEqual((db.images['i2']['usage_review_json'], db.assets['a2']['usage_policy_json']), (IMAGE_FIRST, ASSET_FIRST))

    def test_an_approved_photo_withdrawn_after_the_scan_is_taken_back_in_the_same_run(self):
        db = self.db
        bulk = canonical(self.target)
        db.product('p1'); db.asset('a1', policy=bulk)
        db.image('i1', 'p1', 'a1', review=bulk); db.image('i2', 'p1', 'a1', review=bulk)
        revoked = value(review_mode='OPERATOR', decision='REVOKED', evidence_ref='ops#8')

        def operator():  # commits between the pre-scan, which found nothing to do, and the locks
            db.images['i1']['usage_review_json'] = revoked
            db.before_lock = None
        db.before_lock = operator
        image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual((db.assets['a1']['usage_policy_json'], db.images['i2']['usage_review_json']), (ASSET_FIRST, IMAGE_FIRST))
        self.assertEqual(db.images['i1']['usage_review_json'], revoked)

    def test_a_malformed_decision_is_left_alone_and_the_run_goes_on(self):
        db = self.db
        odd = canonical(dict(workflow='DIRECT_ETL', review_mode='OPERATOR', decision=['REVOKED']))
        db.product('p1'); db.asset('a1'); db.asset('a2')
        db.image('i1', 'p1', 'a1', review=odd); db.image('i2', 'p1', 'a2')
        report = image_usage.run(db, EVIDENCE, write=True)
        self.assertEqual(db.images['i1']['usage_review_json'], odd)
        self.assertEqual(json.loads(db.images['i2']['usage_review_json']), self.target)
        self.assertEqual(report['images_kept'], 1)

    def test_the_evidence_must_name_the_decision_document(self):
        for bad in ('', 'docs/other.md@x#결정', 'docs/design/14-product-image-usage.md@x',
                    'docs/design/14-product-image-usage.md@#결정', 'docs/design/14-product-image-usage.md@zz12345#결정',
                    'docs/design/14-product-image-usage.md@2a5939d#결정 '):
            with self.subTest(bad=bad), self.assertRaisesRegex(Invalid, 'IMAGE_USAGE_EVIDENCE_INVALID'):
                image_usage.run(self.db, bad)

    def test_the_command_plans_by_default_and_applies_on_request(self):
        db = self.db
        db.product('p1'); db.asset('a1'); db.image('i1', 'p1', 'a1')
        with tempfile.TemporaryDirectory() as folder:
            config = Path(folder) / 'mysql.json'
            config.write_text(json.dumps(dict(mysql=dict(contract_version=1, target_id='t', database='d'))), encoding='utf-8')
            for extra, status in (([], 'PLANNED'), (['--apply'], 'APPLIED')):
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    code = image_usage_cli.main(['--mysql-config', str(config), '--evidence-ref', EVIDENCE, *extra],
                                                connect=lambda settings: db)
                self.assertEqual((code, json.loads(out.getvalue())['status']), (0, status))
            self.assertEqual(json.loads(db.images['i1']['usage_review_json']), self.target)


if __name__ == '__main__':
    unittest.main()
