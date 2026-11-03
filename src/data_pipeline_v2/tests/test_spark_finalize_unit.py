"""SparkBatchProcessor.finalize against stub handles: no Spark session, Delta or store."""
import sys
import threading
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(HERE),str(HERE.parent/'data_pipeline')]
from pipeline_v2.adapters.spark_batch import SparkBatchProcessor, deferred
from pipeline_v2.domain.contracts import Invalid, seal


def processor(**calls):
    p = SparkBatchProcessor.__new__(SparkBatchProcessor)
    p._open = lambda:None
    p._cached = None
    p.completed = []
    p._complete_raw = lambda job,manifest,accepted:p.completed.append(accepted)
    p.store = type('Store',(),{'get':lambda self,kind,key:dict(counts=dict(accepted=3))})()
    p._handoff = dict(job='j',frames=[],**{name:deferred(call) for name,call in calls.items()})
    return p


class FinalizeTests(unittest.TestCase):
    job = dict(job_id='j',kind='CRAWL')

    def test_the_cache_append_and_raw_commit_overlap(self):
        started = {name:threading.Event() for name in ('normalized','commit')}
        def call(name, other):
            def run():
                started[name].set()
                # Each finishes only once the other has started: sequential calls would time out.
                if not started[other].wait(5):
                    raise AssertionError('not concurrent')
            return run
        p = processor(normalized=call('normalized','commit'),commit=call('commit','normalized'))
        p.finalize(self.job)
        self.assertEqual(p.completed,[])
        self.assertIsNone(p._handoff)

    def test_a_failed_cache_append_keeps_the_job_open_after_the_raw_commit_ran(self):
        ran = []
        def broken():
            raise Invalid('NORMALIZED_APPEND_FAILED')
        p = processor(normalized=broken,commit=lambda:ran.append('raw'))
        with self.assertRaisesRegex(Invalid,'NORMALIZED_APPEND_FAILED'):
            p.finalize(self.job)
        self.assertEqual(ran,['raw'])

    def test_a_failed_raw_commit_is_completed_from_the_source_copy(self):
        def broken():
            raise Invalid('RAW_COMMIT_FAILED')
        p = processor(normalized=lambda:None,commit=broken)
        p.finalize(self.job)
        self.assertEqual(p.completed,[3])


class RetentionTests(unittest.TestCase):
    """Silver retention (docs/publication-storage-cleanup.md §3.2): a job closes only once every
    normalized row its Gold relied on is stored; the lookup, recovery and Delta are stubs here."""
    proof = dict(kind='DELTA_BATCH_SNAPSHOT',path='lake/runs/j/silver_retention')

    def processor(self, *, retention=True, missing=(), writable=True, kind='CRAWL', handoff=None):
        p = SparkBatchProcessor.__new__(SparkBatchProcessor)
        p._open = lambda:None
        p._cached = None
        p._retained = set()
        p.completed, p.renormalized, p.lookups = [], [], []
        p._complete_raw = lambda job,manifest,accepted:p.completed.append(accepted)
        p._renormalize = lambda job,products:p.renormalized.append(products)
        p.action = lambda name,batch:__import__('contextlib').nullcontext()
        p.server_lake = type('Lake',(),{'writable':writable})()
        silver = dict(retention=dict(retention_contract=1,keys=4,proof=self.proof)) if retention else {}
        records = {('stage','j','bronze'):dict(counts=dict(accepted=3)),('stage','j','gold'):dict(silver=silver)}
        p.records = records

        class Store:
            def get(self, kind, key):
                return records.get((kind,*key))

            def put(self, kind, key, value):
                if (kind,*key) in records:
                    raise AssertionError('immutable record written twice')
                records[(kind,*key)] = value
        p.store = Store()
        answers = list(missing)

        def lookup(proof):
            p.lookups.append(proof)
            return answers.pop(0) if answers else []
        p.delta = type('Delta',(),{'retention_missing':lambda self,proof:lookup(proof)})()
        p._handoff = handoff
        self.job = dict(job_id='j',kind=kind,crawl_batch_id='b')
        return p

    def confirmed(self, p):
        return p.records.get(('stage','j','silver_retention'))

    def test_rows_appended_in_this_process_are_confirmed_without_a_lookup(self):
        ran = []
        p = self.processor(handoff=dict(job='j',frames=[],normalized=deferred(lambda:ran.append('rows')),
            commit=deferred(lambda:ran.append('raw'))))
        p.finalize(self.job)
        self.assertEqual(sorted(ran),['raw','rows'])
        self.assertEqual(p.lookups,[])
        record = self.confirmed(p)
        self.assertEqual((record['method'],record['proof'],record['keys'],record['retention_contract']),
            ('IN_PROCESS',self.proof,4,1))

    def test_another_worker_looks_the_rows_up(self):
        p = self.processor()
        p.finalize(self.job)
        self.assertEqual((p.lookups,p.renormalized),([self.proof],[]))
        self.assertEqual(self.confirmed(p)['method'],'KEY_LOOKUP')

    def race(self, p, other):
        """Another worker stores its record between this worker's check and its write."""
        records, put = p.records, p.store.put

        def racing(kind, key, value):
            records[(kind,*key)] = other
            if other != value:
                raise Invalid('IMMUTABLE_BATCH_RECORD_CONFLICT')
        p.store.put = racing
        return put

    def test_a_concurrent_confirmation_of_the_same_list_stands(self):
        p = self.processor()
        other = seal(dict(stage='silver_retention',status='COMPLETE',job_id='j',retention_contract=1,keys=4,
            proof=self.proof,method='IN_PROCESS',confirmed_at='2026-11-04T00:00:00.000Z'))
        self.race(p, other)
        p.finalize(self.job)
        self.assertEqual(self.confirmed(p),other)

    def test_a_concurrent_record_of_another_list_still_fails(self):
        p = self.processor()
        other = seal(dict(stage='silver_retention',status='COMPLETE',job_id='j',retention_contract=1,keys=5,
            proof=self.proof,method='IN_PROCESS',confirmed_at='2026-11-04T00:00:00.000Z'))
        self.race(p, other)
        with self.assertRaisesRegex(Invalid,'IMMUTABLE_BATCH_RECORD_CONFLICT'):
            p.finalize(self.job)

    def test_finalize_never_appends_and_the_writer_recovers_under_its_lock(self):
        p = self.processor(missing=[['danawa:1','danawa:2'],['danawa:1','danawa:2'],[]])
        # finalize runs under the publish lock: a recovery there could race the process writer.
        with self.assertRaisesRegex(Invalid,'SILVER_RETENTION_PENDING'):
            p.finalize(self.job)
        self.assertEqual((p.renormalized,self.confirmed(p)),([],None))
        p.completed.clear()
        p.complete_retention(self.job)
        self.assertEqual(p.renormalized,[['danawa:1','danawa:2']])
        self.assertEqual(self.confirmed(p)['method'],'RECOVERED')
        # The raw is made whole first: the recovery normalizes from it.
        self.assertEqual(p.completed,[3])

    def test_the_writer_runs_its_own_pending_appends_before_looking(self):
        ran = []
        p = self.processor(handoff=dict(job='j',frames=[],normalized=deferred(lambda:ran.append('rows')),
            commit=deferred(lambda:ran.append('raw'))))
        p.complete_retention(self.job)
        self.assertEqual((sorted(ran),p.lookups,self.confirmed(p)['method']),(['raw','rows'],[],'IN_PROCESS'))

    def test_a_publish_only_worker_stops_instead_of_closing_the_job(self):
        p = self.processor(missing=[['danawa:1'],['danawa:1']],writable=False)
        with self.assertRaisesRegex(Invalid,'SILVER_RETENTION_PENDING'):
            p.finalize(self.job)
        with self.assertRaisesRegex(Invalid,'SILVER_RETENTION_PENDING'):
            p.complete_retention(self.job)
        self.assertEqual((p.renormalized,self.confirmed(p)),([],None))
        # The writer completes it later (BatchRunner.work phase 'process').
        p.server_lake.writable = True
        p.delta = type('Delta',(),{'retention_missing':lambda self,proof,a=[['danawa:1'],[]]:a.pop(0)})()
        p.complete_retention(self.job)
        self.assertEqual(self.confirmed(p)['method'],'RECOVERED')

    def test_rows_still_missing_after_recovery_keep_the_job_open(self):
        p = self.processor(missing=[['danawa:1'],['danawa:1']])
        with self.assertRaisesRegex(Invalid,'SILVER_RETENTION_INCOMPLETE'):
            p.complete_retention(self.job)
        self.assertIsNone(self.confirmed(p))

    def test_a_failed_deferred_append_keeps_the_job_open_and_the_retry_recovers(self):
        def broken():
            raise Invalid('NORMALIZED_APPEND_FAILED')
        p = self.processor(missing=[['danawa:1'],[]],handoff=dict(job='j',frames=[],normalized=deferred(broken),
            commit=deferred(lambda:None)))
        with self.assertRaisesRegex(Invalid,'NORMALIZED_APPEND_FAILED'):
            p.finalize(self.job)
        self.assertIsNone(self.confirmed(p))
        p.complete_retention(self.job)
        self.assertEqual((p.renormalized,self.confirmed(p)['method']),([['danawa:1']],'RECOVERED'))
        p.finalize(self.job)

    def test_a_gold_before_the_contract_has_nothing_to_confirm(self):
        p = self.processor(retention=False)
        p.finalize(self.job)
        self.assertEqual((p.lookups,self.confirmed(p)),([],None))

    def test_a_repair_job_is_confirmed_too_without_a_raw_commit(self):
        p = self.processor(kind='REPAIR')
        p.finalize(self.job)
        self.assertEqual((p.completed,self.confirmed(p)['method']),([],'KEY_LOOKUP'))

    def test_a_confirmed_job_is_not_looked_up_again(self):
        p = self.processor()
        p.finalize(self.job)
        p.finalize(self.job)
        self.assertEqual(len(p.lookups),1)

    def test_a_job_without_silver_rows_is_confirmed_without_a_lookup(self):
        p = self.processor()
        p.records[('stage','j','gold')] = dict(silver=dict(retention=dict(retention_contract=1,keys=0,proof=None)))
        p.finalize(self.job)
        self.assertEqual((p.lookups,self.confirmed(p)['keys']),([],0))


class RunnerRetentionAuditTests(unittest.TestCase):
    """BatchRunner audit of the confirmation record; the processor's own lookup is a stub."""

    def runner(self, status='COMPLETED', confirmed=None, retention=True):
        from pipeline_v2.application.batch import BatchRunner
        from pipeline_v2.domain.contracts import seal
        proof = dict(kind='DELTA_BATCH_SNAPSHOT',path='p')
        gold = dict(silver=dict(retention=dict(retention_contract=1,keys=2,proof=proof))) if retention else {}
        records = {('stage','j','gold'):gold}
        if confirmed is not None:
            records[('stage','j','silver_retention')] = seal(dict(confirmed,proof=confirmed.get('proof',proof)))
        r = BatchRunner.__new__(BatchRunner)
        r.store = type('Store',(),{'get':lambda self,kind,key:records.get((kind,*key))})()
        r.audited = []
        r.processor = type('P',(),{'audit_retention':lambda self,value:r.audited.append(value)})()
        return r, dict(status=status)

    def test_a_completed_job_needs_its_confirmation(self):
        r, job = self.runner()
        with self.assertRaisesRegex(Invalid,'SILVER_RETENTION_UNCONFIRMED'):
            r._audit_retention('j',job)

    def test_an_open_job_is_not_checked_before_finalize(self):
        r, job = self.runner(status='GOLD_COMMITTED')
        r._audit_retention('j',job)
        self.assertEqual(r.audited,[])

    def test_a_confirmation_of_another_list_fails(self):
        r, job = self.runner(confirmed=dict(keys=2,proof=dict(kind='DELTA_BATCH_SNAPSHOT',path='other')))
        with self.assertRaisesRegex(Invalid,'SILVER_RETENTION_CHANGED'):
            r._audit_retention('j',job)

    def test_a_confirmed_job_is_looked_up_again_by_the_processor(self):
        r, job = self.runner(confirmed=dict(keys=2))
        r._audit_retention('j',job)
        self.assertEqual(len(r.audited),1)

    def test_a_job_before_the_contract_passes_without_a_record(self):
        r, job = self.runner(retention=False)
        r._audit_retention('j',job)
        self.assertEqual(r.audited,[])


class CompactTests(unittest.TestCase):
    def processor(self, files):
        from contextlib import nullcontext
        p = SparkBatchProcessor.__new__(SparkBatchProcessor)
        p._open = lambda: None
        p.timing = type('Timing', (), {'measure': lambda self, *a, **k: nullcontext()})()
        compacted = []
        p.delta = type('Delta', (), {'files': lambda self, name: files[name],
            'compact': lambda self, name: compacted.append(name) or dict(files_removed=files[name])})()
        return p, compacted

    def test_only_tables_over_the_file_limit_are_compacted(self):
        p, compacted = self.processor(dict(input_index=30, normalized_history=90))
        done = p.compact(over=64)
        self.assertEqual(compacted, ['normalized_history'])
        self.assertEqual(done['input_index'], dict(skipped=True, files=30))

    def test_without_a_limit_every_table_is_compacted(self):
        p, compacted = self.processor(dict(input_index=1, normalized_history=1))
        p.compact()
        self.assertEqual(compacted, ['input_index', 'normalized_history'])


if __name__ == '__main__':
    unittest.main()
