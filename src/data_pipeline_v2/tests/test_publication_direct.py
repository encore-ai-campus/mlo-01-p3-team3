import copy
import json
import unittest
from unittest.mock import patch
from uuid import UUID

import test_engine as fixtures
from test_publication import MemoryDB
from pipeline_v2.adapters.publication import MySQLPublisher
from pipeline_v2.adapters.files import read
from pipeline_v2.adapters.sources import JsonSource
from pipeline_v2.application.capture import capture
from pipeline_v2.domain.contracts import Invalid, Limits


class DirectSQLTests(unittest.TestCase):
    setUp=fixtures.EngineTests.setUp
    tearDown=fixtures.EngineTests.tearDown
    engine=fixtures.EngineTests.engine
    finish=fixtures.EngineTests.finish
    def sql_engine(self):
        engine=self.engine()
        publisher=MySQLPublisher(dict(target_id='test',database='test'))
        publisher.db=MemoryDB()
        publisher.db.rows['categories']=[dict(id=UUID(fixtures.CATEGORY).hex,code='CHAIR',active=True)]
        engine.publisher=publisher
        return engine,publisher.db

    def test_batched_readback_records_equal_the_per_product_readback(self):
        from pipeline_v2.adapters.sql_audit import service_rows, service_rows_many
        engine,db=self.sql_engine();self.assertEqual(self.finish(engine)['status'],'COMPLETED')
        key=engine._index(engine.state.scope('initial'),0)[0]
        delivery=read(engine.state.root/'jobs'/key/'delivery.json')
        product=engine.processor.materialize(delivery['gold'])
        items=[(product,key)]
        self.assertEqual(service_rows_many(db,items),[service_rows(db,product,key)])

    def test_sql_direct_write_strict_schema_and_tamper_audit(self):
        engine,db=self.sql_engine();result=self.finish(engine)
        self.assertEqual(result['status'],'COMPLETED')
        product=db.rows['products'][0]
        self.assertEqual(product['manufacturer'],'제조사')
        self.assertEqual(product['status'],'ACTIVE')
        self.assertTrue(product['representative_image_id'])
        self.assertEqual(json.loads(product['gold_snapshot_ref_json'])['schema_version'],3)
        self.assertFalse(db.rows['pipeline_publication_guards'])
        self.assertTrue(all(r['active'] for r in db.rows['product_images']))
        key=engine._index(engine.state.scope('initial'),0)[0]
        delivery=read(engine.state.root/'jobs'/key/'delivery.json')
        delivery['product']=engine.processor.materialize(delivery['gold'])
        receipt=engine.state.job(key)['publication']
        db.rows['assets'][0]['checksum']='changed'
        with self.assertRaisesRegex(Invalid,'READBACK_CHANGED'):engine.publisher.audit(delivery,receipt)

    def test_publication_stores_no_body_copy_and_a_rerun_audits_without_one(self):
        engine,db=self.sql_engine();self.assertEqual(self.finish(engine)['status'],'COMPLETED')
        self.assertEqual(db.rows['pipeline_publication_staging'],[])
        key=engine._index(engine.state.scope('initial'),0)[0]
        delivery=read(engine.state.root/'jobs'/key/'delivery.json')
        delivery['product']=engine.processor.materialize(delivery['gold'])
        receipt=engine.state.job(key)['publication']
        engine.publisher.audit(delivery,receipt)
        # A rerun of the completed plan returns the same receipt, still without a copy.
        self.assertEqual(engine.publisher.publish(delivery),receipt)
        self.assertEqual(db.rows['pipeline_publication_staging'],[])
        changed=copy.deepcopy(delivery);changed['product']['display_name']='다른 이름'
        with self.assertRaisesRegex(Invalid,'PUBLICATION_PLAN_CONFLICT'):engine.publisher.publish(changed)
        # The audit ties the rebuilt delivery to the stored plan hash.
        db.rows['pipeline_publications'][0]['plan_hash']='0'*64
        with self.assertRaisesRegex(Invalid,'SQL_PUBLICATION_AUDIT_FAILED'):engine.publisher.audit(delivery,receipt)

    def test_price_history_is_not_written_and_retired_proof_records_are_skipped(self):
        from pipeline_v2.adapters.sql_audit import verify_service
        engine,db=self.sql_engine();self.assertEqual(self.finish(engine)['status'],'COMPLETED')
        self.assertEqual(db.rows['offer_snapshots'],[])
        records=json.loads(db.rows['pipeline_publications'][0]['gold_versions_json'])['service_rows']
        self.assertNotIn('offer_snapshots',{r['table'] for r in records})
        # A completion proof written before the change names price history rows; once they are
        # truncated the proof still verifies, and the other rows are still checked.
        earlier=records+[dict(table='offer_snapshots',identity=dict(snapshot_key='direct-price:x'),hash='0'*64)]
        verify_service(db,earlier)
        db.rows['products'][0]['manufacturer']='changed'
        with self.assertRaisesRegex(Invalid,'READBACK_CHANGED'):verify_service(db,earlier)

    def test_offers_keep_the_current_price_without_price_history_rows(self):
        from datetime import datetime
        publisher=MySQLPublisher(dict(target_id='test',database='test'));db=MemoryDB()
        at='2026-10-18T00:00:00.000Z';raw='r'*24
        group=dict(source_code='danawa',source_product_id='1',retracted_raw_document_ids=[],
            offers=[dict(identity=dict(offer_key='o1',source_seller_id='s',source_offer_id='so',option_key='k'),
                price=dict(observed_at=at,amount='1000',raw_document_id=raw,condition_json='{}'))],
            # Every confirmed seller observation used to become an offer_snapshots row.
            price_observations=[dict(offer_key='o1',raw_document_id=raw,amount=a,currency='KRW',numeric_status='CONFIRMED',
                condition_fingerprint='c'+a,condition_json='{}',observed_at=at) for a in ('1000','1200')])
        with db.transaction():publisher._offers(db,dict(id='p'*32),group,'{}',datetime(2026,10,18))
        self.assertEqual([(r['offer_key'],r['price_amount']) for r in db.rows['offers']],[('o1',1000)])
        self.assertEqual(db.rows['offer_snapshots'],[])

    def test_sql_response_loss_reuses_transaction_and_schema_check(self):
        engine,db=self.sql_engine();engine.tick('initial')
        publish=engine.publisher.publish
        def lost(delivery):publish(delivery);raise OSError('lost')
        with patch.object(db,'preflight',wraps=db.preflight) as preflight:
            with patch.object(engine.publisher,'publish',side_effect=lost):engine.tick('initial')
            key=engine.state.pending()[0]['job_id'];engine.state.update(key,next_retry_at='')
            self.assertEqual(self.finish(engine)['status'],'COMPLETED')
            self.assertEqual(preflight.call_count,1)
        self.assertEqual(len(db.rows['products']),1)
        self.assertEqual(len(db.rows['pipeline_publications']),1)

    def test_unchanged_scope_has_zero_new_data_writes(self):
        engine=self.engine();self.finish(engine)
        before=copy.deepcopy(engine.lake.metrics);writes=engine.publisher.writes
        normalized=engine.processor.metrics['normalized'];reads=engine.processor.metrics['source_rows']
        capture(engine.state,engine.source,'unchanged',fixtures.POLICY,engine.limits)
        self.finish(engine,'unchanged')
        self.assertEqual(engine.lake.metrics['commits'],before['commits'])
        self.assertEqual(engine.lake.metrics['written_rows'],before['written_rows'])
        self.assertEqual(engine.publisher.writes,writes)
        self.assertEqual(engine.processor.metrics['normalized'],normalized)
        self.assertEqual(engine.processor.metrics['source_rows'],reads)

    def test_changed_product_only_gets_new_normalization(self):
        engine=self.engine(products=2);self.finish(engine)
        original=engine.processor.metrics['normalized']
        changed=read(self.root/'source.json');changed[0]['image_state']['image_state_revision']+=1
        from pipeline_v2.adapters.files import write
        write(self.root/'source.json',changed)
        engine.source=engine.processor.source=JsonSource(self.root/'source.json')
        capture(engine.state,engine.source,'changed-one',fixtures.POLICY,engine.limits)
        self.assertEqual(self.finish(engine,'changed-one')['status'],'COMPLETED')
        self.assertEqual(engine.processor.metrics['normalized']-original,1)

    def test_recovery_rewinds_cursor_after_history_block(self):
        engine=self.engine(history_rows=1);self.finish(engine)
        key=engine._index(engine.state.scope('initial'),0)[0]
        engine.limits=engine.processor.limits=Limits(min_free_bytes=1)
        engine.recover(key,'operator://stopped-and-increased-history-cap')
        self.assertEqual(self.finish(engine)['status'],'COMPLETED')

    def test_completed_scope_status_detects_service_tamper(self):
        engine,db=self.sql_engine();self.finish(engine)
        db.rows['products'][0]['manufacturer']='changed'
        with self.assertRaisesRegex(Invalid,'READBACK_CHANGED'):engine.status('initial')

    def test_missing_new_fields_preserve_values_lineage_and_image(self):
        engine,db=self.sql_engine();self.finish(engine)
        key=engine._index(engine.state.scope('initial'),0)[0]
        group=engine.processor.materialize(engine.state.receipt(key,'gold'))
        before=copy.deepcopy(db.rows['products'][0])
        group.update(manufacturer=None,comparison_url=None,images=[])
        group['lineage'].update(manufacturer=None,comparison_url=None)
        with db.transaction():engine.publisher._product(db,group,'b'*64,before['updated_at'],before)
        saved=db.rows['products'][0]
        self.assertEqual(saved['id'],before['id'])
        for field in ('manufacturer','comparison_url','representative_image_id'):
            self.assertEqual(saved[field],before[field])
        self.assertEqual(json.loads(saved['field_lineage_json'])['comparison_url'],json.loads(before['field_lineage_json'])['comparison_url'])
        self.assertEqual(json.loads(saved['field_status_json'])['manufacturer'],'CONFIRMED')

    def operator_writes(self, db):
        """What the image usage policy and recommendation readiness jobs write after publication."""
        approved=json.dumps(dict(scopes=['RECOMMENDATION','EMBEDDING'],decision='APPROVED',review_mode='BULK_POLICY',
            evidence_ref='docs/design/14-product-image-usage.md@x#결정'))
        for asset in db.rows['assets']:asset['usage_policy_json']=approved
        for image in db.rows['product_images']:
            image.update(usage_review_json=approved,gold_recommendation_approved=True,gold_review_snapshot_hash='h'*64)
        for product in db.rows['products']:product['recommendation_ready']=True

    def test_fields_other_jobs_own_are_left_out_of_the_readback_proof(self):
        from pipeline_v2.adapters.sql_audit import verify_service, HASH_VERSION
        engine,db=self.sql_engine();self.assertEqual(self.finish(engine)['status'],'COMPLETED')
        records=json.loads(db.rows['pipeline_publications'][0]['gold_versions_json'])['service_rows']
        self.assertEqual({r['hash_version'] for r in records},{HASH_VERSION})
        self.operator_writes(db)
        verify_service(db,records)
        engine.status('initial')
        # Every field publication owns is still checked, also on the rows those jobs write.
        for table,field,value in (('product_images','active',False),('assets','checksum','changed'),
                                  ('products','catalog_ready',False),('product_images','updated_at','2026-11-04')):
            saved=db.rows[table][0][field];db.rows[table][0][field]=value
            with self.subTest(field=field),self.assertRaisesRegex(Invalid,'READBACK_CHANGED'):verify_service(db,records)
            db.rows[table][0][field]=saved

    def test_a_proof_before_the_split_still_verifies_after_the_owning_jobs_wrote(self):
        from pipeline_v2.adapters.sql_audit import verify_service, normalized
        from pipeline_v2.domain.contracts import digest
        engine,db=self.sql_engine();self.assertEqual(self.finish(engine)['status'],'COMPLETED')
        records=json.loads(db.rows['pipeline_publications'][0]['gold_versions_json'])['service_rows']
        # A proof written before hash_version 2 hashed each whole row as publication left it.
        earlier=[dict(table=r['table'],identity=r['identity'],hash=digest(normalized(db.get(r['table'],r['identity'],locking=False))))
                 for r in records]
        verify_service(db,earlier)
        self.operator_writes(db)
        verify_service(db,earlier)
        db.rows['products'][0]['manufacturer']='changed'
        with self.assertRaisesRegex(Invalid,'READBACK_CHANGED'):verify_service(db,earlier)

    def test_a_republish_keeps_the_recommendation_readiness_another_job_set(self):
        engine,db=self.sql_engine();self.finish(engine)
        key=engine._index(engine.state.scope('initial'),0)[0]
        group=engine.processor.materialize(engine.state.receipt(key,'gold'))
        before=db.rows['products'][0];before['recommendation_ready']=True
        with db.transaction():engine.publisher._product(db,group,'b'*64,before['updated_at'],copy.deepcopy(before))
        self.assertIs(db.rows['products'][0]['recommendation_ready'],True)
        before['recommendation_ready']=False
        with db.transaction():engine.publisher._product(db,group,'c'*64,before['updated_at'],copy.deepcopy(before))
        self.assertIs(db.rows['products'][0]['recommendation_ready'],False)

    def test_a_republish_with_another_representative_image_drops_the_readiness(self):
        engine,db=self.sql_engine();self.finish(engine)
        key=engine._index(engine.state.scope('initial'),0)[0]
        group=engine.processor.materialize(engine.state.receipt(key,'gold'))
        before=db.rows['products'][0];before['recommendation_ready']=True
        self.assertIsNotNone(before['representative_image_id'])
        old=dict(copy.deepcopy(before),representative_image_id=-1)  # readiness was given to another image
        with db.transaction():engine.publisher._product(db,group,'b'*64,before['updated_at'],old)
        self.assertIs(db.rows['products'][0]['recommendation_ready'],False)



class DirectMySQLIdentityTests(unittest.TestCase):
    def transport(self):
        from pipeline_v2.adapters.mysql import DirectMySQL
        db = DirectMySQL.__new__(DirectMySQL)
        db._read_cache, db._pending, db.executed = {}, {}, []
        db.execute = lambda sql, args=(): db.executed.append((sql, args)) or 1
        return db

    def test_absent_rows_wait_in_a_buffer_and_go_in_one_insert_per_table(self):
        db = self.transport()
        links = [dict(product_id='p1', link_observation_key='l%d' % i, gold_evaluation_key='j1') for i in range(3)]
        saved = [db.identity_absent('product_link_observations', key, dict(source_url='u')) for key in links]
        db.identity_absent('product_images', dict(product_id='p1', source_code='danawa', source_product_id='1',
            image_variant='representative', raw_document_id='r', source_version='v'), dict(asset_id='a'))
        self.assertTrue(all(created for _, created in saved))
        self.assertEqual(db.executed, [])
        # Served from the transaction cache before the write.
        self.assertEqual(db.get('product_link_observations', links[0]), saved[0][0])
        db.flush()
        self.assertEqual([sql.split('(')[0].strip() for sql, _ in db.executed],
            ['INSERT INTO `product_link_observations`', 'INSERT INTO `product_images`'])
        self.assertEqual(db.executed[0][0].count('),('), 2)
        self.assertEqual(db._pending, {})

    def absent(self, db, table, key):
        # What prefetch() records for a key it found no row for.
        from pipeline_v2.domain.contracts import canonical
        db._read_cache[(table, canonical(key), True)] = None

    def test_prefetched_absent_rows_of_many_products_go_in_one_parent_first_insert_per_table(self):
        db = self.transport()
        db._deferred = []
        images = []
        for n in ('1', '2'):
            product = dict(product_key='danawa:' + n)
            self.absent(db, 'products', product)
            saved, created = db.identity('products', product, dict(name='p' + n, representative_image_id=None))
            self.assertTrue(created)
            asset = dict(bucket='b', object_key='o' + n)
            self.absent(db, 'assets', asset)
            asset_row, _ = db.identity('assets', asset, dict(kind='PRODUCT_IMAGE'))
            image = dict(product_id=saved['id'], source_code='danawa', source_product_id=n, image_variant='representative',
                raw_document_id='r', source_version='v')
            self.absent(db, 'product_images', image)
            linked, _ = db.identity('product_images', image, dict(asset_id=asset_row['id']))
            images.append(linked['id'])
            # The new product's representative image is not stored yet: the update waits for it.
            db.update('products', dict(id=saved['id']), dict(representative_image_id=linked['id']))
        self.assertEqual(db.executed, [])
        db.flush()
        statements = [sql.split(' SET')[0].split('(')[0].strip() for sql, _ in db.executed]
        self.assertEqual(statements, ['INSERT INTO `products`', 'INSERT INTO `assets`', 'INSERT INTO `product_images`',
            'UPDATE `products`', 'UPDATE `products`'])
        self.assertEqual(db.executed[0][0].count('),('), 1)
        self.assertEqual([args[0] for _, args in db.executed[3:]], images)

    def test_an_update_of_a_buffered_row_goes_into_its_insert(self):
        db = self.transport()
        db._deferred = []
        offer = dict(offer_key='k')
        self.absent(db, 'offers', offer)
        saved, _ = db.identity('offers', offer, dict(price_amount=1))
        db.update('offers', dict(id=saved['id']), dict(price_amount=2))
        db.flush()
        self.assertEqual(len(db.executed), 1)
        sql, args = db.executed[0]
        self.assertIn(2, args)
        self.assertNotIn(1, args)

    def test_a_duplicate_in_a_buffered_insert_keeps_the_held_id_for_absent_rows(self):
        import pymysql
        db = self.transport()
        db._deferred = []
        calls = []
        def execute(sql, args=()):
            calls.append((sql, args))
            if '),(' in sql and sql.startswith('INSERT'):
                raise pymysql.err.IntegrityError(1062, 'Duplicate entry')
            return 1
        db.execute = execute
        db.one = lambda sql, args=(): None
        held = [db.identity_absent('offers', dict(offer_key=k), dict(price_amount=1))[0]['id'] for k in ('a', 'b')]
        db.flush()
        # Both rows were absent after all (the duplicate was elsewhere): each stored with its held id.
        self.assertEqual(len(calls), 3)
        self.assertEqual([args[list(args).index(h)] for (_, args), h in zip(calls[1:], held)], held)

    def test_large_buffered_rows_are_split_below_the_packet_bound(self):
        db = self.transport()
        db._deferred = []
        db.INSERT_BYTES = 1000
        for n in range(5):
            db.identity_absent('pipeline_publication_staging', dict(plan_id='j%d' % n, product_key='p%d' % n),
                dict(body_hash='h', body_json='x' * 400))
        db.flush()
        self.assertEqual([sql.count('),(') + 1 for sql, _ in db.executed], [2, 2, 1])

    def test_a_duplicate_in_a_buffered_insert_is_checked_row_by_row(self):
        import pymysql
        from pipeline_v2.domain.contracts import Invalid
        db = self.transport()
        def duplicate(sql, args=()):
            raise pymysql.err.IntegrityError(1062, 'Duplicate entry')
        db.execute = duplicate
        key = dict(product_id='p1', link_observation_key='l1', gold_evaluation_key='j1')
        db.identity_absent('product_link_observations', key, dict(source_url='u'))
        db.one = lambda sql, args=(): dict(key, id='existing')
        # The caller already holds the buffered id, so another stored row is a conflict.
        with self.assertRaisesRegex(Invalid, 'MYSQL_CONCURRENT_INSERT'):
            db.flush()


if __name__=='__main__':unittest.main()
