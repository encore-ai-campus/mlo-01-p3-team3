"""A detail the collector chose not to fetch (detail_status=not_needed) is no extraction failure in Silver."""
import copy
import json
import tempfile
import unittest
from pathlib import Path

import test_engine as fixtures
from test_silver import reseal
from pipeline_v2.domain.transform import normalize, gold

DETAIL_FIELDS = ('attributes', 'images', 'dimensions', 'manufacturer', 'brand', 'model')


class DetailSkippedTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.item = fixtures.inputs(Path(temporary.name))[0]

    def variant(self, status):
        item = copy.deepcopy(self.item)
        doc, state = item['document'], item['image_state']
        if status != 'ok':
            doc['collector_metadata']['detail_status'] = status
            doc['payload']['detail'] = None
            reseal(doc, state)
        return item

    def observation(self, item):
        rows = normalize(item, fixtures.POLICY)['tables']['product_observations']
        self.assertEqual(len(rows), 1)
        return rows[0], json.loads(rows[0]['field_status_json'])

    def test_not_needed_is_not_collected_and_failed_stays_an_extraction_failure(self):
        failed, failed_status = self.observation(self.variant('failed'))
        skipped, skipped_status = self.observation(self.variant('not_needed'))
        for field in DETAIL_FIELDS:
            if failed_status[field] == 'EXTRACTION_FAILED':
                self.assertEqual(skipped_status[field], 'NOT_COLLECTED', field)
            else:
                self.assertEqual(skipped_status[field], failed_status[field], field)
        self.assertIn('EXTRACTION_FAILED', failed_status.values())
        self.assertNotIn('EXTRACTION_FAILED', skipped_status.values())
        self.assertEqual(skipped['dimension_status'], 'NOT_COLLECTED')
        # Listing values are used exactly as for a failed detail; only the reason differs.
        ignore = {'field_status_json', 'dimension_status', 'record_hash', 'evidence_json', 'evaluation_key',
                  'raw_document_id', 'document_hash', 'observation_key', 'processing_input_fingerprint',
                  'processed_at', 'product_observation_key'}
        self.assertEqual({k: v for k, v in skipped.items() if k not in ignore},
                         {k: v for k, v in failed.items() if k not in ignore})

    def test_a_successful_detail_never_reports_not_collected(self):
        _, status = self.observation(self.variant('ok'))
        self.assertNotIn('NOT_COLLECTED', status.values())
        self.assertNotIn('EXTRACTION_FAILED', status.values())

    def test_gold_of_a_skipped_detail_equals_that_of_a_failed_one(self):
        def product(status):
            output = gold('danawa:11', [normalize(self.variant(status), fixtures.POLICY)], fixtures.POLICY)
            return {k: v for k, v in output.items() if k not in {'source_refs', 'lineage', 'price_observations', 'links',
                                                               'attributes', 'offers'}}
        self.assertEqual(product('not_needed'), product('failed'))


if __name__ == '__main__':
    unittest.main()
