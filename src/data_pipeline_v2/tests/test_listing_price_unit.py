import copy
import json
import unittest

import test_engine as fixtures
import test_publication_direct as direct
from pipeline_v2.domain.transform import listing_price


NOW = '2026-10-16T00:00:00.000Z'


def price(amount, at, raw, kind='LISTING_LOWEST', status='CONFIRMED', currency='KRW'):
    return dict(price_kind=kind, numeric_status=status, currency=currency, amount=amount, observed_at=at, raw_document_id=raw)


class ListingPriceTest(unittest.TestCase):
    def test_newest_agreeing_listing_lowest_price_with_its_smallest_raw(self):
        rows = [price('900', '2026-10-14T00:00:00.000Z', 'a'),
                price('1000', '2026-10-15T00:00:00.000Z', 'c'), price('1000', '2026-10-15T00:00:00.000Z', 'b')]
        self.assertEqual(listing_price(rows, NOW), ('1000', dict(observed_at='2026-10-15T00:00:00.000Z', raw_document_id='b',
                                                           price_kind='LISTING_LOWEST')))

    def test_equal_time_disagreement_falls_back_to_the_previous_time(self):
        rows = [price('900', '2026-10-14T00:00:00.000Z', 'a'),
                price('1000', '2026-10-15T00:00:00.000Z', 'b'), price('1100', '2026-10-15T00:00:00.000Z', 'c')]
        self.assertEqual(listing_price(rows, NOW)[0], '900')

    def test_only_confirmed_positive_krw_listing_lowest_counts(self):
        at = '2026-10-15T00:00:00.000Z'
        ignored = [price('500', at, 'a', kind='SELLER_REPORTED'), price('500', at, 'a', kind='AGGREGATE_REPORTED'),
                   price('500', at, 'a', kind='LISTING_UNCLASSIFIED'), price('500', at, 'a', status='VALUE_CONFLICT'),
                   price('500', at, 'a', currency=None), price('0', at, 'a'), price('-1', at, 'a'), price(None, at, 'a'),
                   price('500', None, 'a')]
        self.assertEqual(listing_price(ignored, NOW), (None, None))
        self.assertEqual(listing_price(ignored + [price('700', '2026-10-10T00:00:00.000Z', 'z')], NOW)[0], '700')

    def test_a_price_older_than_the_age_limit_before_the_newest_observation_is_no_price(self):
        rows = [price('900', '2026-10-01T23:59:59.999Z', 'a'), price('950', '2026-10-02T00:00:00.000Z', 'b')]
        # Fourteen days before 10-16 is 10-02 00:00: that boundary still counts, a moment earlier does not.
        self.assertEqual(listing_price(rows, NOW)[0], '950')
        self.assertEqual(listing_price(rows[:1], NOW), (None, None))
        self.assertEqual(listing_price(rows, None), (None, None))

    def test_the_three_gold_builders_share_the_rule(self):
        from pipeline_v2.adapters import spark_product
        self.assertIs(spark_product.listing_price, listing_price)


class ListingPricePublicationTest(unittest.TestCase):
    setUp = direct.DirectSQLTests.setUp
    tearDown = direct.DirectSQLTests.tearDown
    engine = direct.DirectSQLTests.engine
    finish = direct.DirectSQLTests.finish
    sql_engine = direct.DirectSQLTests.sql_engine

    def published(self):
        engine, db = self.sql_engine()
        self.finish(engine)
        key = engine._index(engine.state.scope('initial'), 0)[0]
        return engine, db, engine.processor.materialize(engine.state.receipt(key, 'gold'))

    def test_listing_price_is_the_published_price_with_its_kind_and_time(self):
        engine, db, group = self.published()
        saved = db.rows['products'][0]
        self.assertEqual(saved['price_krw'], 1000)
        lineage = json.loads(saved['field_lineage_json'])['price_krw']
        self.assertEqual(lineage, group['lineage']['price_krw'])
        self.assertEqual(lineage['price_kind'], 'LISTING_LOWEST')
        self.assertEqual(json.loads(saved['field_status_json'])['price_krw'], 'CONFIRMED')

    def test_older_or_missing_price_never_replaces_the_newer_one(self):
        engine, db, group = self.published()
        before = copy.deepcopy(db.rows['products'][0])
        older = copy.deepcopy(group)
        older['price_krw'] = '800'
        older['lineage']['price_krw'] = dict(group['lineage']['price_krw'], observed_at='2026-10-01T00:00:00.000Z',
                                             raw_document_id='0' * 23 + '2')
        # A Gold that never saw the stored price's evidence cannot overrule it.
        older['source_refs'] = [dict(r, _id='0' * 23 + '2') for r in group['source_refs']]
        with db.transaction():
            engine.publisher._product(db, older, 'b' * 64, before['updated_at'], before)
        self.assertEqual(db.rows['products'][0]['price_krw'], 1000)
        # A Gold payload from before the representative price has no value and no lineage.
        legacy = copy.deepcopy(group)
        legacy.pop('price_krw')
        legacy['lineage'].pop('price_krw')
        with db.transaction():
            engine.publisher._product(db, legacy, 'c' * 64, before['updated_at'], db.rows['products'][0])
        self.assertEqual(db.rows['products'][0]['price_krw'], 1000)

    def test_disagreement_found_later_replaces_the_published_price_with_the_older_choice(self):
        engine, db, group = self.published()
        before = copy.deepcopy(db.rows['products'][0])
        # Another observation at the stored price's time disagrees; Gold, seeing both, falls back.
        fallback = copy.deepcopy(group)
        fallback['price_krw'] = '800'
        fallback['lineage']['price_krw'] = dict(observed_at='2026-10-10T00:00:00.000Z', raw_document_id='0' * 23 + '2',
                                                price_kind='LISTING_LOWEST')
        fallback['source_refs'] = group['source_refs'] + [dict(group['source_refs'][0], _id='0' * 23 + '2')]
        with db.transaction():
            engine.publisher._product(db, fallback, 'b' * 64, before['updated_at'], before)
        saved = db.rows['products'][0]
        self.assertEqual(saved['price_krw'], 800)
        self.assertEqual(json.loads(saved['field_lineage_json'])['price_krw'], fallback['lineage']['price_krw'])

    def test_newer_price_replaces_the_published_one(self):
        engine, db, group = self.published()
        before = copy.deepcopy(db.rows['products'][0])
        newer = copy.deepcopy(group)
        newer['price_krw'] = '1200'
        newer['lineage']['price_krw'] = dict(group['lineage']['price_krw'], observed_at='2026-10-20T00:00:00.000Z')
        with db.transaction():
            engine.publisher._product(db, newer, 'b' * 64, before['updated_at'], before)
        self.assertEqual(db.rows['products'][0]['price_krw'], 1200)

    def test_no_current_price_clears_the_stored_one(self):
        engine, db, group = self.published()
        before = copy.deepcopy(db.rows['products'][0])
        stale = copy.deepcopy(group)
        stale['price_krw'] = None
        stale['lineage']['price_krw'] = None
        with db.transaction():
            engine.publisher._product(db, stale, 'b' * 64, before['updated_at'], before)
        saved = db.rows['products'][0]
        self.assertIsNone(saved['price_krw'])
        self.assertIsNone(json.loads(saved['field_lineage_json'])['price_krw'])
        self.assertEqual(json.loads(saved['field_status_json'])['price_krw'], 'UNKNOWN')

    def test_a_gold_that_never_saw_the_stored_evidence_clears_it_only_past_the_age_limit(self):
        engine, db, group = self.published()
        before = copy.deepcopy(db.rows['products'][0])
        stored_at = json.loads(before['field_lineage_json'])['price_krw']['observed_at']
        unseen = copy.deepcopy(group)
        unseen['price_krw'] = None
        unseen['lineage']['price_krw'] = None
        unseen['source_refs'] = [dict(r, _id='0' * 23 + '2') for r in group['source_refs']]
        with db.transaction():
            engine.publisher._product(db, unseen, 'b' * 64, before['updated_at'], before)
        self.assertEqual(db.rows['products'][0]['price_krw'], 1000)
        # Once its own newest observation is more than the limit past the stored price, it goes.
        from datetime import timedelta
        from pipeline_v2.domain.transform import PRICE_MAX_AGE_DAYS, _instant
        late = (_instant(stored_at) + timedelta(days=PRICE_MAX_AGE_DAYS, seconds=1)).isoformat().replace('+00:00', 'Z')
        unseen['source_refs'] = [dict(r, collected_at=late) for r in unseen['source_refs']]
        current = db.rows['products'][0]
        with db.transaction():
            engine.publisher._product(db, unseen, 'c' * 64, current['updated_at'], current)
        self.assertIsNone(db.rows['products'][0]['price_krw'])


if __name__ == '__main__':
    unittest.main()
