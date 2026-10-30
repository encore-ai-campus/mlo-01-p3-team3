"""A later crawl's image rows supersede the earlier crawls' rows of the same slot (publication layer only:
an in-memory service DB, no Spark, Delta or Mongo)."""
import copy
import unittest

import test_engine as fixtures
from test_publication import MemoryDB
import test_publication_direct as direct


class RetiringDB(MemoryDB):
    """MemoryDB with DirectMySQL.retire_images' semantics (its SQL is checked separately below)."""
    def retire_images(self, product_id, keep, at):
        for row in self.rows['product_images']:
            if (row['product_id'] == product_id and row['active'] and row['image_variant'] in keep
                    and row['id'] != keep[row['image_variant']]):
                row.update(active=False, updated_at=at)


class ImageRetireTests(unittest.TestCase):
    setUp = fixtures.EngineTests.setUp
    tearDown = fixtures.EngineTests.tearDown
    engine = fixtures.EngineTests.engine
    finish = fixtures.EngineTests.finish

    def published(self, products=1):
        engine, db = direct.DirectSQLTests.sql_engine(self) if products == 1 else self.sql_engine_many(products)
        retiring = RetiringDB()
        retiring.rows = db.rows
        engine.publisher.db = retiring
        self.assertEqual(self.finish(engine)['status'], 'COMPLETED')
        return engine, retiring

    def sql_engine_many(self, products):
        from uuid import UUID
        from pipeline_v2.adapters.publication import MySQLPublisher
        engine = self.engine(products=products)
        publisher = MySQLPublisher(dict(target_id='test', database='test'))
        publisher.db = MemoryDB()
        publisher.db.rows['categories'] = [dict(id=UUID(fixtures.CATEGORY).hex, code='CHAIR', active=True)]
        engine.publisher = publisher
        return engine, publisher.db

    def group(self, engine, index=0):
        key = engine._index(engine.state.scope('initial'), 0)[index]
        return engine.processor.materialize(engine.state.receipt(key, 'gold'))

    def recrawl(self, db, engine, group, slots=None, raw='f' * 24):
        """The same product seen by a later crawl: new raw document and source version for `slots`."""
        later = copy.deepcopy(group)
        later['images'] = [dict(image, raw_document_id=raw, source_version='later:' + image['image_slot'])
                           for image in later['images'] if slots is None or image['image_slot'] in slots]
        old = db.get('products', dict(product_key=group['product_key']))
        with db.transaction():
            engine.publisher._product(db, later, 'b' * 64, old['updated_at'], old)
        return db.get('products', dict(product_key=group['product_key']))

    def active(self, db, product_id):
        return sorted((r['image_variant'], r['raw_document_id']) for r in db.rows['product_images']
                      if r['product_id'] == product_id and r['active'])

    def test_a_later_crawl_deactivates_the_earlier_rows_of_its_slots(self):
        engine, db = self.published()
        group = self.group(engine)
        product = self.recrawl(db, engine, group)
        slots = sorted(i['image_slot'] for i in group['images'])
        self.assertEqual(self.active(db, product['id']), [(s, 'f' * 24) for s in slots])
        self.assertEqual(len(db.rows['product_images']), 2 * len(slots))
        representative = db.get('product_images', dict(id=product['representative_image_id']))
        self.assertEqual((representative['raw_document_id'], representative['active']), ('f' * 24, True))

    def test_a_slot_without_a_current_image_keeps_its_rows(self):
        engine, db = self.published()
        group = self.group(engine)
        slots = sorted(i['image_slot'] for i in group['images'])
        self.assertGreater(len(slots), 1)
        product = self.recrawl(db, engine, group, slots={slots[0]})
        earlier = {i['image_slot']: i['raw_document_id'] for i in group['images']}
        self.assertEqual(self.active(db, product['id']),
                         sorted([(slots[0], 'f' * 24)] + [(s, earlier[s]) for s in slots[1:]]))

    def test_other_products_keep_their_rows(self):
        engine, db = self.published(products=2)
        first, second = self.group(engine, 0), self.group(engine, 1)
        other = db.get('products', dict(product_key=second['product_key']))
        before = self.active(db, other['id'])
        self.assertTrue(before)
        self.recrawl(db, engine, first)
        self.assertEqual(self.active(db, other['id']), before)

    def test_a_republished_crawl_keeps_its_own_rows_active(self):
        engine, db = self.published()
        group = self.group(engine)
        product = db.get('products', dict(product_key=group['product_key']))
        before = self.active(db, product['id'])
        with db.transaction():
            engine.publisher._product(db, copy.deepcopy(group), 'b' * 64, product['updated_at'], product)
        self.assertEqual(self.active(db, product['id']), before)

    def test_retraction_still_deactivates_the_retracted_rows(self):
        engine, db = self.published()
        group = self.group(engine)
        earlier = {i['raw_document_id'] for i in group['images']}
        later = copy.deepcopy(group)
        later['images'] = [dict(i, raw_document_id='f' * 24, source_version='later:' + i['image_slot']) for i in later['images']]
        later['retracted_raw_document_ids'] = sorted(earlier)
        old = db.get('products', dict(product_key=group['product_key']))
        with db.transaction():
            engine.publisher._product(db, later, 'b' * 64, old['updated_at'], old)
        rows = [r for r in db.rows['product_images'] if r['product_id'] == old['id']]
        self.assertFalse(any(r['active'] for r in rows if r['raw_document_id'] in earlier))
        self.assertTrue(all(r['active'] for r in rows if r['raw_document_id'] == 'f' * 24))


class RetireImagesSQLTests(unittest.TestCase):
    def transport(self):
        from pipeline_v2.adapters.mysql import DirectMySQL
        db = DirectMySQL.__new__(DirectMySQL)
        db._read_cache, db._pending, db._deferred, db.executed = {}, {}, [], []
        db.execute = lambda sql, args=(): db.executed.append((sql, args)) or 1
        return db

    def test_one_update_per_product_keeps_the_current_rows(self):
        db = self.transport()
        db.retire_images('p1', {'representative': 'i1', 'gallery:1': 'i2'}, 'at')
        (sql, args), = db.executed
        self.assertIn('UPDATE `product_images` SET `active`=0', sql)
        self.assertIn('`active`=1', sql)
        self.assertEqual(args, ('at', 'p1', 'gallery:1', 'representative', 'i2', 'i1'))

    def test_no_current_slot_writes_nothing(self):
        db = self.transport()
        self.assertEqual(db.retire_images('p1', {}, 'at'), 0)
        self.assertEqual(db.executed, [])

    def test_buffered_image_rows_are_written_first_and_cached_rows_dropped(self):
        from unittest import mock
        from pipeline_v2.domain.contracts import canonical
        db = self.transport()
        db.identity_absent('product_images', dict(product_id='p1', source_code='danawa', source_product_id='1',
            image_variant='representative', raw_document_id='r', source_version='v'), dict(asset_id='a'))
        db._read_cache[('product_images', canonical(dict(id='old')), False)] = dict(id='old', product_id='p1', active=True)
        order = []
        with mock.patch.object(db, 'flush', side_effect=lambda: order.append('flush')):
            db.execute = lambda sql, args=(): order.append(sql.split(' ')[0]) or 1
            db.retire_images('p1', {'representative': 'new'}, 'at')
        self.assertEqual(order, ['flush', 'UPDATE'])
        self.assertFalse(any(key[0] == 'product_images' for key in db._read_cache))

    def test_nothing_buffered_needs_no_flush(self):
        from unittest import mock
        db = self.transport()
        with mock.patch.object(db, 'flush') as flush:
            db.retire_images('p1', {'representative': 'new'}, 'at')
        flush.assert_not_called()

if __name__ == '__main__':
    unittest.main()
