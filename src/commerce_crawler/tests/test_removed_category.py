"""A category the site took down redirects its first listing page home: removed, not a failure."""
import json
import tempfile
import unittest
from pathlib import Path

from product_collector import quality
from product_collector.checkpoint import ACCEPTED_REMOVALS, open_collection
from product_collector.core import Category, RequestClient, collect
from product_collector.danawa import DanawaAdapter
from test_product_collector import FakeSession, detail, listing

ADAPTER = DanawaAdapter()


def home(category_id, location=None):
    return (302, '', {'Location': location or f'https://www.danawa.com/?cate={category_id}'})


def pages(count, overrides):
    """Categories "1".."count" with one product each; overrides replace a listing response."""
    result = {}
    for i in range(1, count + 1):
        code = str(100 + i)
        result[ADAPTER.category_url(str(i))] = overrides.get(str(i), listing(code))
        result[f'https://prod.danawa.com/info/?pcode={code}'] = detail(code)
    return result


def categories(count):
    return [Category(str(i)) for i in range(1, count + 1)]


def run(count, overrides, store=None):
    session = FakeSession(pages(count, overrides))
    raw, _, report = collect(ADAPTER, RequestClient(None, interval=0, session=session), categories(count),
                             total_limit=None, checkpoint=store)
    if store is not None:
        store.state(report['result'])  # as the CLI does after the export
    return raw, report, session


def resume(store, count, responses):
    session = FakeSession(responses)
    raw, _, report = collect(ADAPTER, RequestClient(None, interval=0, session=session), categories(count),
                             total_limit=None, checkpoint=store)
    store.state(report['result'])
    return raw, report, session


class RemovedCategoryTests(unittest.TestCase):
    def test_redirect_home_is_removed_and_run_completed(self):
        raw, report, _ = run(11, {'3': home('3')})
        category = report['categories'][2]
        self.assertEqual((category['status'], category['reason']), ('removed', 'redirect_to_home'))
        self.assertEqual(category['pages'][0]['status'], 'removed')
        self.assertEqual(report['result'], 'completed')
        self.assertEqual(report['errors'], [])
        self.assertEqual(report['removed_categories'],
                         [{'category_id': '3', 'category_name': None, 'location': 'https://www.danawa.com/?cate=3'}])
        self.assertEqual(len(raw), 10)
        self.assertEqual([r['location'] for r in report['requests'] if r.get('location')],
                         ['https://www.danawa.com/?cate=3'])
        alerts = quality.evaluate([], report)['alerts']
        self.assertIn({'signal': 'category_removed', 'category_id': '3'}, alerts)

    def test_other_redirects_stay_failures(self):
        for location in ('https://www.danawa.com/?cate=4', 'https://www.danawa.com/login?cate=3',
                         'https://evil.example/?cate=3', 'https://prod.danawa.com/?cate=3'):
            with self.subTest(location=location):
                _, report, _ = run(11, {'3': home('3', location)})
                self.assertEqual(report['categories'][2]['status'], 'request_failed')
                self.assertEqual(report['result'], 'partial')
                self.assertEqual(report['removed_categories'], [])

    def test_redirect_after_page_one_stays_a_failure(self):
        class Templates:
            categories = {'1': {}}
            def supports(self, category_id):
                return category_id == '1'
            def request(self, category_id, page):
                return [{'categoryCode': category_id, 'page': page}], {}
        class Session(FakeSession):
            def post(self, url, **kwargs):
                return self.get(url, **kwargs)
        adapter = DanawaAdapter()
        adapter.pagination_templates = Templates()
        responses = {adapter.category_url(str(i)): listing(str(100 + i)) for i in range(2, 12)}
        responses[adapter.category_url('1')] = home('1')
        cats = [Category('1', start_page=2)] + [Category(str(i)) for i in range(2, 12)]
        report = collect(adapter, RequestClient(None, interval=0, session=Session(responses)), cats,
                         total_limit=None, collect_details=False)[2]
        self.assertEqual(report['categories'][0]['status'], 'request_failed')
        self.assertEqual(report['result'], 'partial')

    def test_many_removals_look_like_an_outage(self):
        # Three of forty (under 10%) is over the count limit; one of five is over the share.
        for count, removed in ((40, ('2', '5', '9')), (5, ('2',))):
            with self.subTest(count=count):
                _, report, _ = run(count, {c: home(c) for c in removed})
                statuses = {(c['status'], c['reason']) for c in report['categories'] if c['category_id'] in removed}
                self.assertEqual(statuses, {('request_failed', 'redirect_to_home_rejected')})
                self.assertEqual(report['result'], 'partial')
                self.assertEqual(report['removed_categories'], [])
                self.assertEqual(report['removed_categories_rejected'], list(removed))
                self.assertEqual(len([e for e in report['errors'] if e['stage'] == 'listing']), len(removed))

    def test_two_of_thirty_are_accepted(self):
        _, report, _ = run(30, {'2': home('2'), '7': home('7')})
        self.assertEqual(report['result'], 'completed')
        self.assertEqual([c['category_id'] for c in report['removed_categories']], ['2', '7'])

    def test_resume_of_failed_listing_completes_without_new_details(self):
        """The c4f2de7c case: a partial run whose only failure was that listing, resumed by this code."""
        with tempfile.TemporaryDirectory() as root:
            with open_collection(Path(root), ADAPTER, {}) as store:
                _, first, _ = run(11, {'3': (500, 'Server error')}, store)
                self.assertEqual(first['result'], 'partial')
                directory = store.directory
            with open_collection(Path(root), ADAPTER, {}) as store:
                self.assertEqual(store.directory, directory)
                raw, report, session = resume(store, 11, {ADAPTER.category_url('3'): home('3')})
                self.assertEqual([url for url, _ in session.calls], [ADAPTER.category_url('3')])
                self.assertEqual(report['result'], 'completed')
                self.assertEqual(store.status, 'completed')
                self.assertEqual(len(raw), 10)
                self.assertTrue(all(r['detail_status'] == 'ok' for r in raw))
                self.assertEqual(report['previous_errors'][0]['stage'], 'listing')
            self.assertFalse((Path(root) / 'active_run.json').exists())

    def test_accepted_removal_is_not_requested_again_but_counts_on_resume(self):
        with tempfile.TemporaryDirectory() as root:
            with open_collection(Path(root), ADAPTER, {}) as store:
                _, first, _ = run(30, {'2': home('2'), '7': (500, 'Server error')}, store)
                self.assertEqual(first['result'], 'partial')
            with open_collection(Path(root), ADAPTER, {}) as store:
                # 7 is removed now and 2 stays removed without a request: two of thirty are accepted.
                _, report, session = resume(store, 30, {ADAPTER.category_url('7'): home('7')})
                self.assertEqual([url for url, _ in session.calls], [ADAPTER.category_url('7')])
                self.assertEqual(report['result'], 'completed')
                self.assertEqual([c['category_id'] for c in report['removed_categories']], ['2', '7'])

    def test_third_removal_on_resume_fails_all_three(self):
        with tempfile.TemporaryDirectory() as root:
            with open_collection(Path(root), ADAPTER, {}) as store:
                run(30, {'2': home('2'), '5': home('5'), '7': (500, 'Server error')}, store)
            with open_collection(Path(root), ADAPTER, {}) as store:
                _, report, _ = resume(store, 30, {ADAPTER.category_url('7'): home('7')})
                self.assertEqual(report['result'], 'partial')
                self.assertEqual(report['removed_categories_rejected'], ['2', '5', '7'])
            with open_collection(Path(root), ADAPTER, {}) as store:
                # The rejected ones are asked again; a site that recovered lists them as usual.
                responses = {ADAPTER.category_url(c): listing(str(100 + int(c))) for c in ('2', '5', '7')}
                responses.update({f'https://prod.danawa.com/info/?pcode={100 + int(c)}': detail(str(100 + int(c)))
                                  for c in ('2', '5', '7')})
                _, report, session = resume(store, 30, responses)
                self.assertEqual(report['result'], 'completed')
                self.assertEqual(report['removed_categories'], [])
                self.assertNotIn('removed_categories_rejected', report)


def accept(directory, *category_ids):
    """What launcher accept-removals writes into the run."""
    (Path(directory) / ACCEPTED_REMOVALS).write_text(json.dumps({'categories': [
        {'category_id': c, 'accepted_at': '2026-11-03T00:00:00+00:00'} for c in category_ids]}), encoding='utf-8')


class AcceptedRemovalTests(unittest.TestCase):
    def rejected_run(self, root, removed=('2', '5', '7')):
        with open_collection(Path(root), ADAPTER, {}) as store:
            _, report, _ = run(30, {c: home(c) for c in removed}, store)
            self.assertEqual(report['removed_categories_rejected'], list(removed))
            return store.directory

    def test_accepted_rejections_complete_the_run_after_one_more_check(self):
        with tempfile.TemporaryDirectory() as root:
            directory = self.rejected_run(root)
            accept(directory, '2', '5', '7')
            with open_collection(Path(root), ADAPTER, {}) as store:
                responses = {ADAPTER.category_url(c): home(c) for c in ('2', '5', '7')}
                _, report, session = resume(store, 30, responses)
            # Each accepted category is asked once more and still redirects home.
            self.assertEqual(sorted(url for url, _ in session.calls), sorted(responses))
            self.assertEqual(report['result'], 'completed')
            self.assertEqual([c['category_id'] for c in report['removed_categories']], ['2', '5', '7'])
            self.assertEqual([c['category_id'] for c in report['accepted_removals']], ['2', '5', '7'])
            self.assertNotIn('removed_categories_rejected', report)
            self.assertEqual({c['status'] for c in report['categories'] if c['category_id'] in ('2', '5', '7')}, {'removed'})

    def test_only_the_accepted_ones_skip_the_limit(self):
        with tempfile.TemporaryDirectory() as root:
            directory = self.rejected_run(root, ('2', '5', '7', '9'))
            accept(directory, '2', '5')
            with open_collection(Path(root), ADAPTER, {}) as store:
                _, report, _ = resume(store, 30, {ADAPTER.category_url(c): home(c) for c in ('2', '5', '7', '9')})
            # 7 and 9 are judged alone: two of thirty pass the limits, so the run completes.
            self.assertEqual(report['result'], 'completed')
            self.assertEqual([c['category_id'] for c in report['accepted_removals']], ['2', '5'])
            self.assertEqual([c['category_id'] for c in report['removed_categories']], ['2', '5', '7', '9'])
        with tempfile.TemporaryDirectory() as root:
            directory = self.rejected_run(root, ('2', '5', '7', '9', '11'))
            accept(directory, '2', '5')
            with open_collection(Path(root), ADAPTER, {}) as store:
                _, report, _ = resume(store, 30, {ADAPTER.category_url(c): home(c) for c in ('2', '5', '7', '9', '11')})
            # Three unaccepted ones still look like an outage; the accepted two are removed.
            self.assertEqual(report['result'], 'partial')
            self.assertEqual(report['removed_categories_rejected'], ['7', '9', '11'])
            self.assertEqual([c['category_id'] for c in report['removed_categories']], ['2', '5'])

    def test_an_accepted_category_that_lists_again_is_collected(self):
        with tempfile.TemporaryDirectory() as root:
            directory = self.rejected_run(root)
            accept(directory, '2', '5', '7')
            with open_collection(Path(root), ADAPTER, {}) as store:
                responses = {ADAPTER.category_url(c): listing(str(100 + int(c))) for c in ('2', '5', '7')}
                responses.update({f'https://prod.danawa.com/info/?pcode={100 + int(c)}': detail(str(100 + int(c)))
                                  for c in ('2', '5', '7')})
                raw, report, _ = resume(store, 30, responses)
            self.assertEqual(report['result'], 'completed')
            self.assertEqual(len(raw), 30)
            self.assertEqual(report['removed_categories'], [])
            self.assertNotIn('accepted_removals', report)


if __name__ == '__main__':
    unittest.main()
