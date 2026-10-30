import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock


class MemoryTraceTest(unittest.TestCase):
    def test_trace_records_one_line_per_request_with_growing_sites(self):
        import tracemalloc
        from pipeline_v2.interfaces.batch_cli import MemoryTrace
        with tempfile.TemporaryDirectory() as root:
            trace = MemoryTrace(Path(root)/'memory.jsonl')
            try:
                trace.record(1,'batch-work')
                kept = [bytearray(1024) for _ in range(2000)]
                trace.record(2,'batch-work')
            finally:
                tracemalloc.stop()
            rows = [json.loads(l) for l in (Path(root)/'memory.jsonl').read_text().splitlines()]
        self.assertEqual([r['served'] for r in rows],[1,2])
        self.assertEqual(rows[0]['command'],'batch-work')
        self.assertTrue(all(r['top'] and 'traced_mb' in r and 'objects' in r for r in rows))
        # The 2 MB kept between the two requests is the top growing site of the second line.
        self.assertGreater(rows[1]['top'][0]['grew_kb'],1500)
        self.assertIn('test_memory_trace_unit.py',rows[1]['top'][0]['site'])
        self.assertEqual(len(kept),2000)

    def test_serve_records_only_when_enabled(self):
        import tracemalloc
        from pipeline_v2.adapters.files import write
        from pipeline_v2.interfaces.batch_cli import build_parser, serve
        runner = SimpleNamespace(processor=SimpleNamespace(),timing=SimpleNamespace(flush=lambda:None),
            status=lambda job:dict(status='QUEUED',job_id=job))
        parser = build_parser()
        for enabled in (False,True):
            with tempfile.TemporaryDirectory() as root:
                spool, trace = Path(root)/'spool', Path(root)/'memory.jsonl'
                args = parser.parse_args(['--config','unused.json','batch-serve','--spool',str(spool),'--poll-seconds','0.01'])
                env = {'PIPELINE_V2_MEMORY_TRACE':str(trace)} if enabled else {}
                with mock.patch.dict(os.environ,env):
                    if not enabled:
                        os.environ.pop('PIPELINE_V2_MEMORY_TRACE',None)
                    result = {}
                    worker = threading.Thread(target=lambda:result.update(serve(args,parser,runner,None)))
                    worker.start()
                    try:
                        write(spool/'inbox'/'0.json',dict(argv=['batch-status','--job','j0']))
                        for _ in range(500):
                            if (spool/'outbox'/'0.json').exists():
                                break
                            threading.Event().wait(0.01)
                    finally:
                        (spool/'stop').write_text('')
                        worker.join(30)
                        if tracemalloc.is_tracing():
                            tracemalloc.stop()
                self.assertEqual(result,dict(status='STOPPED',served=1))
                if enabled:
                    rows = [json.loads(l) for l in trace.read_text().splitlines()]
                    self.assertEqual([(r['served'],r['command']) for r in rows],[(1,'batch-status')])
                else:
                    self.assertFalse(trace.exists())

    def test_trace_failure_does_not_stop_the_worker(self):
        import tracemalloc
        from pipeline_v2.adapters.files import write
        from pipeline_v2.interfaces.batch_cli import MemoryTrace, build_parser, serve
        runner = SimpleNamespace(processor=SimpleNamespace(),timing=SimpleNamespace(flush=lambda:None),
            status=lambda job:dict(status='QUEUED',job_id=job))
        parser = build_parser()
        with tempfile.TemporaryDirectory() as root:
            spool = Path(root)/'spool'
            args = parser.parse_args(['--config','unused.json','batch-serve','--spool',str(spool),'--poll-seconds','0.01'])
            failing = mock.patch.object(MemoryTrace,'record',side_effect=OSError('disk full'))
            with mock.patch.dict(os.environ,{'PIPELINE_V2_MEMORY_TRACE':str(Path(root)/'memory.jsonl')}), failing:
                result = {}
                worker = threading.Thread(target=lambda:result.update(serve(args,parser,runner,None)))
                worker.start()
                try:
                    for name in ('0','1'):
                        write(spool/'inbox'/f'{name}.json',dict(argv=['batch-status','--job','j'+name]))
                        for _ in range(500):
                            if (spool/'outbox'/f'{name}.json').exists():
                                break
                            threading.Event().wait(0.01)
                finally:
                    (spool/'stop').write_text('')
                    worker.join(30)
                    if tracemalloc.is_tracing():
                        tracemalloc.stop()
            self.assertEqual(result,dict(status='STOPPED',served=2))

    def test_serve_releases_free_heap_after_each_request(self):
        from pipeline_v2.adapters.files import write
        from pipeline_v2.interfaces import batch_cli
        runner = SimpleNamespace(processor=SimpleNamespace(),timing=SimpleNamespace(flush=lambda:None),
            status=lambda job:dict(status='QUEUED',job_id=job))
        parser = batch_cli.build_parser()
        with tempfile.TemporaryDirectory() as root:
            spool = Path(root)/'spool'
            args = parser.parse_args(['--config','unused.json','batch-serve','--spool',str(spool),'--poll-seconds','0.01'])
            with mock.patch.object(batch_cli,'release_free_heap') as release, mock.patch.dict(os.environ,{}):
                os.environ.pop('PIPELINE_V2_MEMORY_TRACE',None)
                result = {}
                worker = threading.Thread(target=lambda:result.update(batch_cli.serve(args,parser,runner,None)))
                worker.start()
                try:
                    for name in ('0','1'):
                        write(spool/'inbox'/f'{name}.json',dict(argv=['batch-status','--job','j'+name]))
                        for _ in range(500):
                            if (spool/'outbox'/f'{name}.json').exists():
                                break
                            threading.Event().wait(0.01)
                finally:
                    (spool/'stop').write_text('')
                    worker.join(30)
            self.assertEqual(result,dict(status='STOPPED',served=2))
            self.assertEqual(release.call_count,2)

    def test_release_free_heap_is_a_no_op_without_glibc(self):
        from pipeline_v2.interfaces.batch_cli import release_free_heap
        with mock.patch('ctypes.CDLL',side_effect=OSError('no libc')):
            release_free_heap()


if __name__ == '__main__':
    unittest.main()
