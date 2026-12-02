"""LocalBatchProcessor worker processes: same bytes as one process, same failure, pool closed.

Neighbours are the local file stand-ins (file ledger, file broker, file lake); no Spark, Delta or Mongo.
"""
import hashlib
import shutil
import tempfile
import unittest
from pathlib import Path

import test_engine as fixtures
from pipeline_v2.adapters.batch_local import LocalBatchProcessor, silver_parse
from pipeline_v2.batch_bootstrap import runtime
from pipeline_v2.domain.contracts import Invalid
from pipeline_v2.legacy.errors import Conflict


def fail_at(value, bad):
    if value in bad:
        raise Conflict('BAD_VALUE', f'value {value}')
    return value * 2


class Lake:
    def close(self):
        self.closed = True


def processor(workers):
    return LocalBatchProcessor(None, None, Lake(), None, None, {}, workers=workers)


class WorkerOrderTests(unittest.TestCase):
    def test_results_keep_input_order(self):
        tasks = [(n, ()) for n in range(40)]
        one, three = processor(1), processor(3)
        try:
            self.assertEqual(list(three._ordered(fail_at, tasks)), list(one._ordered(fail_at, tasks)))
        finally:
            three.close()

    def test_first_failure_in_input_order_is_raised_with_its_code(self):
        tasks = [(n, (7, 31)) for n in range(40)]
        for workers in (1, 3):
            with self.subTest(workers=workers):
                p = processor(workers)
                seen = []
                try:
                    with self.assertRaises(Conflict) as caught:
                        for value in p._ordered(fail_at, tasks):
                            seen.append(value)
                finally:
                    p.close()
                self.assertEqual(caught.exception.code, 'BAD_VALUE')
                self.assertEqual(str(caught.exception), 'BAD_VALUE: value 7')
                self.assertEqual(seen, [n * 2 for n in range(7)])

    def test_invalid_from_a_worker_is_the_same_invalid(self):
        p = processor(2)
        try:
            with self.assertRaises(Invalid) as caught:
                list(p._ordered(silver_parse, [(None, 'x', {}), (None, 'y', {})]))
        finally:
            p.close()
        self.assertEqual(str(caught.exception), 'IMMUTABLE_SOURCE_UNAVAILABLE')

    def test_close_stops_the_pool_and_closes_the_lake(self):
        p = processor(2)
        pool = p.start_pool()
        self.assertEqual(len(pool._processes), 2)
        p.close()
        self.assertIsNone(p._pool)
        self.assertTrue(p.lake.closed)
        with self.assertRaises(RuntimeError):
            pool.submit(fail_at, 1, ())

    def test_worker_count_must_be_a_positive_integer(self):
        for value in (0, -1, 1.5, '2', True):
            with self.subTest(value=value), self.assertRaises(Invalid):
                processor(value)


class WorkerEquivalenceTests(unittest.TestCase):
    def run_batch(self, root, workers, items):
        config = dict(batch_config_version=1, mode='local', target='test-batch',
            state_root=str(root/'state'), lake_root=str(root/'lake'), publication_root=str(root/'sql'),
            broker_root=str(root/'broker'), admission=dict(storage_allowed=True, quarantine_allowed=True),
            policy=fixtures.POLICY, batch_limits={}, python_workers=workers)
        crawl = dict(schema_version=1, crawl_batch_id='crawl-1', status='SOURCE_COMPLETE',
            required_sources=['danawa'], completed_sources=['danawa'], event_count=len(items),
            input_sha256='0' * 64, started_at='2026-10-16T00:00:00.000Z',
            completed_at='2026-10-16T01:00:00.000Z', input_semantics='OBSERVATION_SNAPSHOT')
        with runtime(config) as (runner, outbox):
            self.assertEqual(runner.processor.workers, workers)
            outbox.prepare(crawl, items)
            outbox.relay('crawl-1')
            job = runner.submit('crawl-1')['job_id']
            report = runner.work(job)
            stages = {name: runner.store.get('stage', [job, name]) for name in ('bronze', 'silver', 'gold')}
        self.assertEqual(report['status'], 'COMPLETED')
        # Every lake row and commit proof, and every published product, byte for byte.
        files = {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
                 for folder in ('lake', 'sql') for p in sorted((root/folder).rglob('*.json'))}
        outputs = {name: {k: v[k] for k in ('proofs', 'keys', 'counts', 'changed_products') if k in v}
                   for name, v in stages.items()}
        return report['stages']['publication']['resolutions'], files, outputs

    def test_three_workers_write_the_same_bytes_as_one(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            (base/'input').mkdir()
            items = fixtures.inputs(base/'input', products=12, observations=2)
            # Same root for both: the file lake's identity, and so every proof, names its root.
            one = self.run_batch(base/'run', 1, items)
            shutil.rmtree(base/'run')
            three = self.run_batch(base/'run', 3, items)
        self.assertEqual(one[0], three[0])
        self.assertTrue(one[1])
        self.assertEqual(one[1], three[1])
        self.assertEqual(one[2], three[2])


if __name__ == '__main__':
    unittest.main()
