"""Legacy JSONL compatibility and bounded startup I/O; no HTTP requests."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from product_collector.checkpoint import CollectionCheckpoint, encoded, export_checkpoint
from product_collector.core import Category, RequestClient, collect, payload_hash
from product_collector.danawa import DanawaAdapter
from test_product_collector import FakeSession, listing
from test_gallery_assets import gallery


def legacy_checkpoint(directory, storage='jsonl-v1'):
    """Write a run as an earlier writer did, without the checkpoint writer: jsonl-v1 keeps product files."""
    adapter = DanawaAdapter()
    raw, _, report = collect(adapter, RequestClient(None, interval=0,
        session=FakeSession({adapter.category_url('1'): listing('11', '12')})),
        [Category('1', limit=None)], total_limit=None, collect_details=False)
    raw[0]['payload']['detail'] = adapter.parse_detail(gallery('11', 2)[0], raw[0]['payload']['listings'][0])
    for row in raw:
        row['detail_status'] = 'ok' if row['product_id'] == '11' else 'not_requested'
        row['payload_hash'] = payload_hash(row['payload'])
    event = {'seq': 1, 'records': [{'raw': row, 'normalized': adapter.normalize(row)} for row in raw],
             'categories': report['categories'],
             'requests': [{'id': i + 1, 'data': r} for i, r in enumerate(report['requests'])],
             'report': {k:v for k,v in report.items() if k not in {'requests', 'categories', 'updated_at'}}}
    directory.mkdir(parents=True, exist_ok=True)
    (directory/'run_config.json').write_text(json.dumps({'job_id':directory.name,'storage':storage,'config':{}}), encoding='utf-8')
    body=encoded(event)
    (directory/'checkpoint_events.jsonl').write_text('\n'+encoded({'event':event,'sha256':hashlib.sha256(body.encode()).hexdigest()})+'\n',encoding='utf-8')
    (directory/'checkpoint_state.json').write_text(json.dumps({'job_id':directory.name,'status':'running','commit':1}),encoding='utf-8')
    for item in event['records'] if storage=='jsonl-v1' else ():
        for folder, value in [('product_raw',item['raw']),('products',item['normalized'])]:
            (directory/folder).mkdir(exist_ok=True)
            (directory/folder/f"danawa_{item['raw']['product_id']}.json").write_text(json.dumps(value),encoding='utf-8')
    return adapter


def mirror_bytes(directory):
    return {p.relative_to(directory).as_posix():p.read_bytes() for folder in ('product_raw','products')
            for p in (directory/folder).glob('*.json')}


class ResumeStartupTests(unittest.TestCase):
    def test_legacy_checkpoint_resumes_without_touching_its_old_product_files(self):
        with tempfile.TemporaryDirectory() as root:
            directory=Path(root)/'legacy'
            adapter=legacy_checkpoint(directory)
            original_files={name:(directory/name).read_bytes() for name in
                            ('run_config.json','checkpoint_events.jsonl','checkpoint_state.json')}
            mirrors=mirror_bytes(directory)
            original=Path.read_text
            def reading(path,*args,**kwargs):
                if path.parent.name in {'products','product_raw'}:
                    self.fail('startup read an old product file')
                return original(path,*args,**kwargs)
            events=[]
            with patch.object(Path,'read_text',reading):
                store=CollectionCheckpoint(directory,adapter,{},progress=events.append)
            self.assertEqual([e['stage'] for e in events], ['checkpoint_read','checkpoint_read','checkpoint_ready'])
            for name,value in original_files.items():
                self.assertEqual((directory/name).read_bytes(),value)
            session=FakeSession({'https://prod.danawa.com/info/?pcode=12':gallery('12',1)[0]})
            raw,normal,_=collect(adapter,RequestClient(None,interval=0,session=session),
                [Category('1',limit=None)],total_limit=None,checkpoint=store)
            self.assertEqual([url for url,_ in session.calls],['https://prod.danawa.com/info/?pcode=12'])
            self.assertTrue(all(r['detail_status']=='ok' for r in raw))
            self.assertTrue(all(n['raw_payload_hash']==r['payload_hash'] for n,r in zip(normal,raw)))
            # The old layout keeps its format mark and its product files, which are no longer updated.
            self.assertEqual(json.loads((directory/'run_config.json').read_text(encoding='utf-8'))['storage'],'jsonl-v1')
            self.assertEqual(mirror_bytes(directory),mirrors)

    def test_new_run_is_jsonl_v2_without_product_files(self):
        with tempfile.TemporaryDirectory() as root:
            adapter=DanawaAdapter()
            store=CollectionCheckpoint(Path(root)/'new',adapter,{})
            raw,_,_=collect(adapter,RequestClient(None,interval=0,session=FakeSession({adapter.category_url('1'):listing('11','12')})),
                            [Category('1',limit=None)],total_limit=None,collect_details=False,checkpoint=store)
            self.assertEqual(len(raw),2)
            self.assertEqual(json.loads((store.directory/'run_config.json').read_text(encoding='utf-8'))['storage'],'jsonl-v2')
            self.assertFalse((store.directory/'product_raw').exists() or (store.directory/'products').exists())
            self.assertEqual(len(CollectionCheckpoint(store.directory,readonly=True)),2)

    def test_unknown_storage_format_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            directory=Path(root)/'legacy'
            adapter=legacy_checkpoint(directory)
            config=json.loads((directory/'run_config.json').read_text(encoding='utf-8'))
            (directory/'run_config.json').write_text(json.dumps({**config,'storage':'jsonl-v9'}),encoding='utf-8')
            with self.assertRaisesRegex(ValueError,'jsonl-v9'):
                CollectionCheckpoint(directory,adapter,{})

    def test_kill_after_journal_fsync_before_state_restores_the_saved_event(self):
        for layout in ('jsonl-v1','jsonl-v2'):
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as root:
                directory=Path(root)/'run'
                adapter=legacy_checkpoint(directory,storage=layout)
                store=CollectionCheckpoint(directory,adapter,{})
                state_before=(directory/'checkpoint_state.json').read_bytes()
                row=store.load(('danawa','12'))
                row.update(detail_status='request_failed',detail_error='synthetic failure')
                # The state file is the last write of a save: failing it is a kill right after the journal fsync.
                with patch('product_collector.checkpoint.atomic_json',side_effect=OSError('killed before state')):
                    with self.assertRaises(OSError):
                        store.save([row],store.current_report(),[])
                self.assertEqual((directory/'checkpoint_state.json').read_bytes(),state_before)
                restored=CollectionCheckpoint(directory,adapter,{})
                self.assertEqual(restored.sequence,2)
                self.assertEqual(restored.load(('danawa','12'))['detail_error'],'synthetic failure')
                # Resumed work continues from the journal; the cursor follows on the next save.
                restored.save([],restored.current_report(),[])
                state=json.loads((directory/'checkpoint_state.json').read_text(encoding='utf-8'))
                self.assertEqual(state['commit'],3)

    def test_kill_after_state_replace_needs_nothing_on_reopen(self):
        with tempfile.TemporaryDirectory() as root:
            directory=Path(root)/'run'
            adapter=legacy_checkpoint(directory,storage='jsonl-v2')
            store=CollectionCheckpoint(directory,adapter,{})
            row=store.load(('danawa','12'))
            row.update(detail_status='request_failed',detail_error='saved')
            store.save([row],store.current_report(),[])
            saved={name:(directory/name).read_bytes() for name in ('checkpoint_events.jsonl','checkpoint_state.json')}
            restored=CollectionCheckpoint(directory,adapter,{})  # a new process after the kill
            self.assertEqual({name:(directory/name).read_bytes() for name in saved},saved)
            self.assertEqual((restored.sequence,restored.load(('danawa','12'))['detail_error']),(2,'saved'))

    def test_interrupt_after_a_failed_save_exports_the_journal(self):
        with tempfile.TemporaryDirectory() as root:
            directory=Path(root)/'run'
            adapter=legacy_checkpoint(directory,storage='jsonl-v2')
            store=CollectionCheckpoint(directory,adapter,{})
            row=store.load(('danawa','12'))
            row.update(detail_status='request_failed',detail_error='pending write')
            with patch('product_collector.checkpoint.atomic_json',side_effect=OSError('interrupted state write')):
                with self.assertRaises(OSError):
                    store.save([row],store.current_report(),[])
            store.interrupt([],status='failed')
            exported={r['product_id']:r for r in map(json.loads,(directory/'product_raw.jsonl').read_text(encoding='utf-8').splitlines())}
            self.assertEqual(exported['12']['detail_error'],'pending write')
            self.assertEqual(json.loads((directory/'checkpoint_state.json').read_text(encoding='utf-8'))['status'],'failed')

    def test_copy_on_write_does_not_change_durable_records_on_failed_page_save(self):
        with tempfile.TemporaryDirectory() as root:
            directory=Path(root)/'legacy'
            adapter=legacy_checkpoint(directory)
            store=CollectionCheckpoint(directory,adapter,{})
            before={key:store.load(key) for key in store.keys()}
            original=adapter.normalize
            def normalize(raw):
                if raw['product_id']=='12': raise KeyboardInterrupt()
                return original(raw)
            with patch.object(adapter,'normalize',side_effect=normalize):
                with self.assertRaises(KeyboardInterrupt):
                    collect(adapter,RequestClient(None,interval=0,session=FakeSession({adapter.category_url('2'):listing('11','12')})),
                            [Category('1',limit=None),Category('2',limit=None)],total_limit=None,
                            collect_details=False,checkpoint=store)
            self.assertEqual({key:store.load(key) for key in store.keys()},before)

    def test_loaded_records_are_private_copies_of_the_journal(self):
        with tempfile.TemporaryDirectory() as root:
            directory=Path(root)/'legacy'
            adapter=legacy_checkpoint(directory)
            store=CollectionCheckpoint(directory,adapter,{})
            key=('danawa','11')
            first=store.load(key)
            first['detail_status']='changed in memory only'
            self.assertEqual(store.load(key)['detail_status'],'ok')
            self.assertEqual(store.detail_status(key),'ok')
            self.assertEqual(store.category_ids(key),('1',))
            # A save moves the product's position to the new event; the old line stays as it was.
            first['detail_status']='request_failed'
            store.save([first],store.current_report(),[])
            self.assertEqual((store.load(key)['detail_status'],store.detail_status(key)),('request_failed','request_failed'))
            self.assertEqual(CollectionCheckpoint(directory,adapter,{}).load(key)['detail_status'],'request_failed')

    def test_tampered_journal_still_fails_checksum_validation(self):
        with tempfile.TemporaryDirectory() as root:
            directory=Path(root)/'legacy'
            adapter=legacy_checkpoint(directory)
            journal=directory/'checkpoint_events.jsonl'
            envelope=json.loads(journal.read_text(encoding='utf-8'))
            envelope['event']['records'][0]['raw']['product_id']='99'
            journal.write_text(json.dumps(envelope),encoding='utf-8')
            with self.assertRaisesRegex(ValueError,'해시'):
                CollectionCheckpoint(directory,adapter,{})

    def test_missing_state_opens_from_the_journal(self):
        with tempfile.TemporaryDirectory() as root:
            directory=Path(root)/'legacy'
            adapter=legacy_checkpoint(directory)
            (directory/'checkpoint_state.json').unlink()
            (directory/'products/danawa_11.json').unlink()
            store=CollectionCheckpoint(directory,adapter,{})
            self.assertEqual((store.sequence,len(store)),(1,2))
            self.assertFalse((directory/'products/danawa_11.json').exists())  # old files are not rebuilt

    def test_state_ahead_of_a_missing_journal_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            directory=Path(root)/'legacy'
            adapter=legacy_checkpoint(directory)
            (directory/'checkpoint_events.jsonl').unlink()
            with self.assertRaisesRegex(ValueError,'checkpoint_events'):
                CollectionCheckpoint(directory,adapter,{})
            with self.assertRaisesRegex(ValueError,'checkpoint_events'):
                export_checkpoint(directory)


if __name__ == '__main__':
    unittest.main()
