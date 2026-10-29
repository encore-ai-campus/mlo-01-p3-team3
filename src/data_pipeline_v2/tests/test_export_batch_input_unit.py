import hashlib
import json
import os
import sys
import tempfile
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'tools'))


class Collection:
    def __init__(self, rows):
        self.rows = rows

    def find(self, query, projection=None):
        wanted = set(query['observation_key']['$in'])
        found = [dict(r) for r in self.rows if r['observation_key'] in wanted]
        if projection:
            found = [{k: v for k, v in r.items() if projection.get(k)} for r in found]
        return found


def fake_pymongo(raw, states):
    client = mock.MagicMock()
    client.get_database.return_value = {'raw_products': Collection(raw), 'ingestion_observations': Collection(states)}
    pymongo = types.ModuleType('pymongo')
    pymongo.MongoClient = lambda *a, **k: client
    pymongo.ReadPreference = types.SimpleNamespace(PRIMARY='primary')
    concern = types.ModuleType('pymongo.read_concern')
    concern.ReadConcern = lambda level: level
    return {'pymongo': pymongo, 'pymongo.read_concern': concern}


class ExportBatchInputTest(unittest.TestCase):
    def setUp(self):
        base = datetime(2026, 10, 15, 7, 0, tzinfo=timezone.utc)
        # Not in key order, and collected_at out of order, so first/last come from min/max.
        self.raw = [dict(_id='6ad49248229dd89d103da1c%d' % i, observation_key='k%03d' % i,
                         collected_at=base + timedelta(minutes=(i * 37) % 250), payload={'n': i, 'text': '가' * i})
                    for i in range(250)]
        self.states = [dict(_id='s', observation_key='k%03d' % i, image_state_vector=[], image_state_revision=i,
                            image_state_fingerprint='f', image_state_checked_at=base) for i in range(250)]
        self.keys = ['k%03d' % i for i in reversed(range(250))]

    def run_export(self, root, keys, raw=None):
        import export_batch_input
        (root/'keys.json').write_text(json.dumps(keys))
        argv = ['--mongo-uri-env', 'URI', '--database', 'd', '--replica-set', 'rs', '--keys', str(root/'keys.json'),
                '--batch', 'v2load-t-0001', '--output', str(root/'in.jsonl'), '--manifest', str(root/'in.crawl.json')]
        with mock.patch.dict(sys.modules, fake_pymongo(raw or self.raw, self.states)), mock.patch.dict(os.environ, URI='x'):
            return export_batch_input.main(argv)

    def test_streamed_output_matches_the_whole_batch_bytes(self):
        from pipeline_v2.domain.contracts import canonical, utc
        from pipeline_v2.legacy.mongo import wire_document
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            self.assertEqual(self.run_export(root, self.keys), 0)
            body = (root/'in.jsonl').read_bytes()
            manifest = json.loads((root/'in.crawl.json').read_text())
            self.assertEqual(sorted(p.name for p in root.iterdir()), ['in.crawl.json', 'in.jsonl', 'keys.json'])
        # The former implementation: every row in key order, joined, then encoded.
        by_key = {r['observation_key']: r for r in self.raw}
        states = {s['observation_key']: s for s in self.states}
        rows = []
        for key in self.keys:
            doc = wire_document(dict(by_key[key]))
            state = {k: v for k, v in states[key].items() if k != '_id'}
            state = dict(state, raw_document_id=doc['_id'], image_state_checked_at=state['image_state_checked_at'].isoformat())
            rows.append(dict(document=doc, image_state=state))
        expected = ''.join(canonical(r) + '\n' for r in rows).encode('utf-8')
        times = sorted(utc(r['document']['collected_at']) for r in rows)
        self.assertEqual(body, expected)
        self.assertEqual((manifest['input_sha256'], manifest['input_bytes'], manifest['event_count']),
                         (hashlib.sha256(expected).hexdigest(), len(expected), 250))
        self.assertEqual((manifest['source_collected_from'], manifest['source_collected_to']), (times[0], times[-1]))

    def test_missing_observation_leaves_no_output(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            with self.assertRaises(SystemExit) as raised:
                self.run_export(root, self.keys + ['k999'])
            self.assertEqual(str(raised.exception), 'SOURCE_OBSERVATION_MISSING')
            self.assertEqual(sorted(p.name for p in root.iterdir()), ['keys.json'])


if __name__ == '__main__':
    unittest.main()
