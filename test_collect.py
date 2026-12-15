"""Local unit tests for the read-only Gate public market collector (R10)."""
import json
import os
import tempfile
import unittest

import collect
from collect import (book_summary, candle_summary, closed_4h_window_summary,
                     dataset_age, freshness_verdict, impact, liquidity_block,
                     overall_status, pair_info_summary, sha256_file,
                     ticker_summary, trade_summary, window_trades_summary)


def book_payload(current=1000000, update=999000,
                 bids=(('0.18853', '10000'),), asks=(('0.18869', '10000'),)):
    return {'fetched_at': 1001,
            'data': {'current': current, 'update': update,
                     'bids': [list(x) for x in bids],
                     'asks': [list(x) for x in asks]}}


def trade_rows():
    return {'fetched_at': 101, 'data': [
        {'id': '1', 'currency_pair': 'GEOD_USDT', 'side': 'buy',
         'price': '0.2', 'amount': '100', 'create_time_ms': '100000'},
        {'id': '2', 'currency_pair': 'GEOD_USDT', 'side': 'sell',
         'price': '0.2', 'amount': '20', 'create_time_ms': '100100'},
        {'id': '2', 'currency_pair': 'GEOD_USDT', 'side': 'sell',
         'price': '0.2', 'amount': '20', 'create_time_ms': '100100'},
    ]}


def window_page(rows, fetched_at=10000, status=200):
    return {'fetched_at': fetched_at, 'http_status': status,
            'url': 'https://api.gateio.ws/api/v4/spot/trades', 'data': rows}


def window_row(tid, side, price, amount, ms):
    return {'id': str(tid), 'currency_pair': 'GEOD_USDT', 'side': side,
            'price': str(price), 'amount': str(amount), 'create_time_ms': str(ms)}


class TestBook(unittest.TestCase):
    def test_ok_and_spread(self):
        x = book_summary(book_payload(), 'GEOD_USDT')
        self.assertEqual(x['status'], 'ok')
        self.assertEqual(x['quality_flags'], [])
        self.assertTrue(x['fresh_at_capture'])
        self.assertAlmostEqual(x['spread_pct'], 0.0848311330, places=5)
        self.assertAlmostEqual(x['mid'], 0.18861, places=10)
        self.assertIsNotNone(x['impact']['450']['buy'])
        self.assertIsNotNone(x['impact']['1500']['buy'])
        self.assertIsNotNone(x['impact']['2500']['sell'])
        self.assertEqual(sorted(x['impact'], key=int),
                         ['250', '450', '500', '1000', '1500', '2500'])

    def test_stale_is_flagged_not_silent(self):
        p = book_payload()
        p['fetched_at'] = 1800
        x = book_summary(p, 'GEOD_USDT')
        self.assertEqual(x['status'], 'ok')
        self.assertEqual(x['freshness'], 'stale')
        self.assertFalse(x['fresh_at_capture'])
        self.assertIn('stale_capture_clock', x['quality_flags'])

    def test_unsorted_bids_rejected(self):
        p = book_payload(bids=(('0.18853', '10'), ('0.18860', '10')))
        with self.assertRaises(ValueError):
            book_summary(p, 'GEOD_USDT')

    def test_crossed_book_rejected(self):
        p = book_payload(bids=(('0.19', '10'),), asks=(('0.18', '10'),))
        with self.assertRaises(ValueError):
            book_summary(p, 'GEOD_USDT')

    def test_empty_payload_rejected(self):
        with self.assertRaises(ValueError):
            book_summary({'fetched_at': 1, 'data': {}}, 'GEOD_USDT')

    def test_thin_side_is_market_fact_not_quality_failure(self):
        asks = tuple((('%.5f' % (0.18869 + i * 0.00001)), '1') for i in range(100))
        x = book_summary(book_payload(asks=asks), 'GEOD_USDT')
        self.assertEqual(x['thin_side'], 'bids')
        self.assertEqual(x['book_depth_status'], 'thin')
        self.assertIn('thin_book_side', x['market_flags'])
        self.assertNotIn('thin_book_side', x['quality_flags'])
        self.assertEqual(x['level_coverage']['missing_bids'], 99)

    def test_full_limit_flags_deeper_levels_unknown(self):
        bids = [('0.18853', '1')] * 100
        asks = [('0.18869', '1')] * 100
        x = book_summary(book_payload(bids=bids, asks=asks), 'GEOD_USDT')
        self.assertTrue(x['depth_truncated'])
        self.assertIn('unknown', x['truncation_note'])


class TestImpact(unittest.TestCase):
    def test_full_fill(self):
        x = impact([['1.0', '500']], 1.0, 450, 'buy')
        self.assertTrue(x['full_fill'])
        self.assertAlmostEqual(x['filled_pct'], 100.0, places=4)
        self.assertAlmostEqual(x['impact_pct'], 0.0, places=6)

    def test_partial_fill_reported(self):
        x = impact([['1.0', '100']], 1.0, 450, 'buy')
        self.assertFalse(x['full_fill'])
        self.assertAlmostEqual(x['filled_pct'], 22.2222, places=3)
        self.assertAlmostEqual(x['notional_usdt'], 100.0, places=6)

    def test_sell_walks_bids(self):
        x = impact([['1.0', '1000']], 1.0, 450, 'sell')
        self.assertTrue(x['full_fill'])
        self.assertAlmostEqual(x['base_filled'], 450.0, places=6)

    def test_empty_side_returns_none(self):
        self.assertIsNone(impact([], 1.0, 450, 'buy'))

    def test_non_finite_level_rejected(self):
        with self.assertRaises(ValueError):
            impact([['nan', '1']], 1.0, 450, 'buy')


class TestPairInfo(unittest.TestCase):
    def test_tradable(self):
        r = {'fetched_at': 1, 'data': {'id': 'GEOD_USDT', 'trade_status': 'tradable',
                                       'min_quote_amount': '3'}}
        x = pair_info_summary(r, 'GEOD_USDT')
        self.assertEqual(x['status'], 'ok')
        self.assertEqual(x['trade_status'], 'tradable')
        self.assertEqual(x['quality_flags'], [])
        self.assertIsNone(x['source_time'])

    def test_not_tradable_is_flagged(self):
        r = {'fetched_at': 1, 'data': {'id': 'GEOD_USDT', 'trade_status': 'untradable'}}
        x = pair_info_summary(r, 'GEOD_USDT')
        self.assertIn('not_tradable', x['quality_flags'])

    def test_pair_mismatch_rejected(self):
        r = {'fetched_at': 1, 'data': {'id': 'DBR_USDT', 'trade_status': 'tradable'}}
        with self.assertRaises(ValueError):
            pair_info_summary(r, 'GEOD_USDT')


class TestTicker(unittest.TestCase):
    def payload(self, **kw):
        row = {'currency_pair': 'GEOD_USDT', 'last': '0.19113',
               'lowest_ask': '0.1912', 'highest_bid': '0.1910',
               'quote_volume': '68119.39', 'base_volume': '356000.1',
               'change_percentage': '1.2', 'high_24h': '0.2', 'low_24h': '0.18'}
        row.update(kw)
        return {'fetched_at': 1, 'data': [row]}

    def test_freshness_is_unknown_without_source_timestamp(self):
        x = ticker_summary(self.payload(), 'GEOD_USDT')
        self.assertEqual(x['status'], 'ok')
        self.assertEqual(x['freshness'], 'unknown')
        self.assertFalse(x['freshness_known'])
        self.assertIsNone(x['source_time'])
        self.assertIsNone(x['source_epoch_s'])
        self.assertIsNone(x['stale_threshold_s'])
        self.assertIn('HTTP fetch time', x['freshness_note'])

    def test_crossed_ticker_rejected(self):
        with self.assertRaises(ValueError):
            ticker_summary(self.payload(lowest_ask='0.19', highest_bid='0.20'),
                           'GEOD_USDT')


class TestTrades(unittest.TestCase):
    def test_net_and_dedup(self):
        x = trade_summary(trade_rows(), 'GEOD_USDT')
        self.assertEqual(x['count'], 2)
        self.assertAlmostEqual(x['buy_usdt'], 20.0, places=6)
        self.assertAlmostEqual(x['sell_usdt'], 4.0, places=6)
        self.assertAlmostEqual(x['net_usdt'], 16.0, places=6)
        self.assertEqual(x['status'], 'ok')
        self.assertEqual(x['aggregation'], 'cross_run_deduped_increment')

    def test_create_time_ms_absent_falls_back(self):
        r = {'fetched_at': 101, 'data': [
            {'id': '9', 'currency_pair': 'DBR_USDT', 'side': 'buy',
             'price': '0.01', 'amount': '10', 'create_time': '100'}]}
        x = trade_summary(r, 'DBR_USDT')
        self.assertEqual(x['count'], 1)
        self.assertAlmostEqual(x['last_trade_age_s'], 1.0, places=3)

    def test_unknown_side_is_dropped_and_flagged(self):
        r = {'fetched_at': 101, 'data': [
            {'id': '1', 'currency_pair': 'DBR_USDT', 'side': 'buy',
             'price': '0.01', 'amount': '10', 'create_time_ms': '100000'},
            {'id': '2', 'currency_pair': 'DBR_USDT', 'side': 'unknown',
             'price': '0.01', 'amount': '10', 'create_time_ms': '100100'}]}
        x = trade_summary(r, 'DBR_USDT')
        self.assertEqual(x['count'], 1)
        self.assertIn('unknown_side_dropped', x['quality_flags'])

    def test_pair_mismatch_rejected(self):
        with self.assertRaises(ValueError):
            trade_summary(trade_rows(), 'DBR_USDT')

    def test_empty_trades_rejected(self):
        with self.assertRaises(ValueError):
            trade_summary({'fetched_at': 1, 'data': []}, 'GEOD_USDT')

    def test_all_cross_run_duplicates_is_no_new_trades(self):
        r = {'fetched_at': 101, 'data': [
            {'id': '5', 'currency_pair': 'GEOD_USDT', 'side': 'buy',
             'price': '0.2', 'amount': '10', 'create_time_ms': '100000'}]}
        x = trade_summary(r, 'GEOD_USDT', seen_ids=['5'])
        self.assertEqual(x['status'], 'no_new_trades')
        self.assertEqual(x['freshness'], 'unknown')
        self.assertIn('no_new_trades_since_last_run', x['quality_flags'])


class TestWindow(unittest.TestCase):
    def setUp(self):
        self._limit = collect.TRADE_PAGE_LIMIT
        collect.TRADE_PAGE_LIMIT = 2

    def tearDown(self):
        collect.TRADE_PAGE_LIMIT = self._limit

    def test_full_window_aggregate(self):
        rows = [window_row(1, 'buy', 0.2, 100, 995000),
                window_row(2, 'sell', 0.2, 50, 997000)]
        x = window_trades_summary([window_page(rows)], 'GEOD_USDT', 900, 0, 1000, 12)
        self.assertEqual(x['status'], 'ok')
        self.assertEqual(x['count'], 2)
        self.assertAlmostEqual(x['buy_usdt'], 20.0, places=6)
        self.assertAlmostEqual(x['sell_usdt'], 10.0, places=6)
        self.assertEqual(x['aggregation'], 'fixed_window_full_coverage')
        self.assertFalse(x['absorb_eligible'])

    def test_empty_window_is_its_own_state(self):
        x = window_trades_summary([window_page([])], 'GEOD_USDT', 900, 0, 1000, 12)
        self.assertEqual(x['status'], 'zero_trades_in_window')
        self.assertEqual(x['count'], 0)
        self.assertIsNone(x['source_time'])
        self.assertEqual(x['freshness'], 'unknown')
        self.assertEqual(x['quality_flags'], [])
        self.assertIn('zero_trades_in_covered_window', x['market_flags'])

    def test_pagination_truncation_flagged(self):
        rows = [window_row(i, 'buy', 0.2, 1, 995000 + i) for i in (1, 2)]
        pages = [window_page(rows) for _ in range(12)]
        x = window_trades_summary(pages, 'GEOD_USDT', 900, 0, 1000, 12)
        self.assertEqual(x['status'], 'truncated')
        self.assertIn('pagination_truncated', x['quality_flags'])
        self.assertIn('lower bound', x['note'])

    def test_duplicate_ids_counted_once(self):
        rows = [window_row(7, 'buy', 0.2, 10, 995000),
                window_row(7, 'buy', 0.2, 10, 995000)]
        x = window_trades_summary([window_page(rows)], 'GEOD_USDT', 900, 0, 1000, 12)
        self.assertEqual(x['count'], 1)
        self.assertEqual(x['dropped']['duplicate_id'], 1)

    def test_out_of_window_rows_dropped(self):
        rows = [window_row(1, 'buy', 0.2, 10, 995000),
                window_row(2, 'buy', 0.2, 10, 100)]
        x = window_trades_summary([window_page(rows)], 'GEOD_USDT', 900, 100, 1000, 12)
        self.assertEqual(x['count'], 1)
        self.assertEqual(x['dropped']['out_of_window'], 1)

    def test_window_ignores_cross_run_state(self):
        rows = [window_row(1, 'buy', 0.2, 10, 995000)]
        x = window_trades_summary([window_page(rows)], 'GEOD_USDT', 900, 0, 1000, 12)
        self.assertEqual(x['count'], 1)
        self.assertEqual(x['aggregation'], 'fixed_window_full_coverage')

    def test_page_error_without_rows_is_error_state(self):
        x = window_trades_summary([{'error': 'URLError: timed out', 'http_status': None}],
                                  'GEOD_USDT', 900, 0, 1000, 12)
        self.assertEqual(x['status'], 'error')
        self.assertIn('window_request_failed', x['quality_flags'])


class TestCandles(unittest.TestCase):
    def bars(self):
        return {'fetched_at': 1850, 'data': [
            ['0', '10', '0.2', '0.21', '0.19', '0.2', '50', 'true'],
            ['900', '0', '0.2', '0.2', '0.2', '0.2', '0', 'true'],
            ['1800', '10', '0.2', '0.2', '0.2', '0.2', '50', 'false'],
        ]}

    def test_unclosed_bar_dropped(self):
        x = candle_summary(self.bars(), 900, 100, 2)
        self.assertEqual(x['count'], 2)
        self.assertEqual(x['dropped']['unclosed'], 1)
        self.assertTrue(x['continuity']['ok'])
        self.assertEqual(x['zero_volume_count'], 1)
        self.assertAlmostEqual(x['quote_volume_total'], 10.0, places=8)
        self.assertEqual(x['status'], 'ok')

    def test_below_required_closed_bars_flagged(self):
        x = candle_summary(self.bars(), 900, 197, 192)
        self.assertEqual(x['status'], 'incomplete')
        self.assertIn('below_required_closed_bars', x['quality_flags'])
        self.assertEqual(x['required_closed_min'], 192)

    def test_gap_detected(self):
        r = {'fetched_at': 4000, 'data': [
            ['0', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
            ['900', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
            ['2700', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
        ]}
        x = candle_summary(r, 900, 3, 2)
        self.assertFalse(x['continuity']['ok'])
        self.assertEqual(x['continuity']['gaps'][0]['missing_bars'], 1)
        self.assertIn('gap_in_series', x['quality_flags'])

    def test_ohlc_violation_rejected(self):
        r = {'fetched_at': 4000, 'data': [
            ['0', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
            ['900', '10', '0.2', '0.2', '0.25', '0.2', '50', 'true'],
        ]}
        x = candle_summary(r, 900, 2, 1)
        self.assertEqual(x['count'], 1)
        self.assertEqual(x['dropped']['ohlc_invalid'], 1)
        self.assertIn('rows_rejected', x['quality_flags'])

    def test_all_unclosed_raises(self):
        r = {'fetched_at': 1850, 'data': [
            ['1800', '10', '0.2', '0.2', '0.2', '0.2', '50', 'false']]}
        with self.assertRaises(ValueError):
            candle_summary(r, 900, 100, 96)

    def test_misaligned_dropped(self):
        r = {'fetched_at': 4000, 'data': [
            ['0', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
            ['1000', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
        ]}
        x = candle_summary(r, 900, 2, 1)
        self.assertEqual(x['count'], 1)
        self.assertEqual(x['dropped']['misaligned'], 1)

    def test_15m_keeps_every_closed_bar(self):
        rows = [[str(i * 900), '1', '0.2', '0.2', '0.2', '0.2', '5', 'true']
                for i in range(40)]
        x = candle_summary({'fetched_at': 40 * 900, 'data': rows}, 900, 100, 2)
        self.assertEqual(len(x['bars']), 40)
        self.assertNotIn('bars_omitted', x)

    def test_196_closed_hour_bars_pass_192_requirement(self):
        rows = [[str(i * 3600), '1', '0.2', '0.2', '0.2', '0.2', '5', 'true']
                for i in range(196)]
        x = candle_summary({'fetched_at': 196 * 3600 + 60, 'data': rows}, 3600, 197, 192)
        self.assertEqual(x['count'], 196)
        self.assertEqual(x['status'], 'ok')

    def test_future_bar_dropped(self):
        r = {'fetched_at': 1000, 'data': [
            ['0', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
            ['3600', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
        ]}
        x = candle_summary(r, 900, 2, 1)
        self.assertEqual(x['count'], 1)
        self.assertEqual(x['dropped']['clock_skew'], 1)


class TestStatus(unittest.TestCase):
    def test_ok(self):
        slots = [{'status': 'ok', 'freshness': 'fresh', 'quality_flags': []}]
        self.assertEqual(overall_status(slots), 'ok')

    def test_unknown_freshness_never_reported_as_plain_ok(self):
        slots = [{'status': 'ok', 'freshness': 'fresh', 'quality_flags': []},
                 {'status': 'ok', 'freshness': 'unknown', 'quality_flags': []}]
        self.assertEqual(overall_status(slots), 'ok_with_unknown_freshness')

    def test_stale_is_degraded(self):
        slots = [{'status': 'ok', 'freshness': 'stale', 'quality_flags': []}]
        self.assertEqual(overall_status(slots), 'degraded')

    def test_quality_flag_is_degraded(self):
        slots = [{'status': 'ok', 'freshness': 'fresh',
                  'quality_flags': ['stale_last_trade']}]
        self.assertEqual(overall_status(slots), 'degraded')

    def test_no_new_trades_is_degraded(self):
        slots = [{'status': 'no_new_trades', 'freshness': 'unknown',
                  'quality_flags': ['no_new_trades_since_last_run']}]
        self.assertEqual(overall_status(slots), 'degraded')

    def test_partial_on_single_error(self):
        slots = [{'status': 'ok', 'freshness': 'fresh', 'quality_flags': []},
                 {'status': 'error', 'freshness': 'unknown', 'quality_flags': []}]
        self.assertEqual(overall_status(slots), 'partial')

    def test_failed_when_everything_errors(self):
        slots = [{'status': 'error'}, {'status': 'invalid'}]
        self.assertEqual(overall_status(slots), 'failed')

    def test_dataset_age_uses_source_epoch(self):
        slot = {'source_epoch_s': 1000.0, 'stale_threshold_s': 600}
        self.assertAlmostEqual(dataset_age(slot, 1300.0), 300.0, places=6)
        self.assertEqual(freshness_verdict(dataset_age(slot, 1300.0),
                                           slot['stale_threshold_s']), 'fresh')

    def test_freshness_verdict_unknown_without_threshold_or_age(self):
        self.assertEqual(freshness_verdict(10.0, None), 'unknown')
        self.assertEqual(freshness_verdict(None, 600), 'unknown')
        self.assertEqual(freshness_verdict(10.0, 600), 'fresh')
        self.assertEqual(freshness_verdict(601.0, 600), 'stale')


class TestManifest(unittest.TestCase):
    def test_sha256_of_known_bytes(self):
        fd, path = tempfile.mkstemp()
        os.write(fd, b'abc')
        os.close(fd)
        try:
            self.assertEqual(sha256_file(path),
                             'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad')
        finally:
            os.unlink(path)

    def test_latest_json_is_serialisable(self):
        doc = {'a': 1.5, 'b': None}
        self.assertEqual(json.loads(json.dumps(doc))['a'], 1.5)


class TestClosedFourHourWindow(unittest.TestCase):
    def setUp(self):
        self._limit = collect.TRADE_PAGE_LIMIT
        collect.TRADE_PAGE_LIMIT = 2
        self.cut = 1750003200  # exactly on a UTC 4h boundary

    def tearDown(self):
        collect.TRADE_PAGE_LIMIT = self._limit

    def candle(self, open_ts, quote):
        return {'fetched_at': open_ts + 14400, 'http_status': 200,
                'data': [[str(open_ts), str(quote), '0.2', '0.2', '0.2', '0.2',
                          str(quote / 0.2), 'true']]}

    def pages(self):
        rows = [window_row(1, 'buy', 0.2, 100, (self.cut - 1000) * 1000),
                window_row(2, 'sell', 0.2, 50, (self.cut - 900) * 1000)]
        return [window_page(rows, fetched_at=self.cut)]

    def test_aligned_window_matches_candle_volume(self):
        res = {'cut': self.cut, 'pages': self.pages(),
               'candle': self.candle(self.cut - 14400, 30.0)}
        x = closed_4h_window_summary(res, 'GEOD_USDT')
        self.assertEqual(x['window_kind'], 'closed_utc_4h')
        self.assertTrue(x['cross_check']['aligned'])
        self.assertTrue(x['cross_check']['applicable'])
        self.assertAlmostEqual(x['cross_check']['trades_quote_volume'], 30.0, places=6)
        self.assertAlmostEqual(x['cross_check']['candle_quote_volume'], 30.0, places=6)
        self.assertEqual(x['cross_check']['agreement'], 'match')
        self.assertFalse(x['absorb_eligible'])
        self.assertFalse(x['accumulation_signal'])

    def test_volume_mismatch_is_not_usable(self):
        res = {'cut': self.cut, 'pages': self.pages(),
               'candle': self.candle(self.cut - 14400, 60.0)}
        x = closed_4h_window_summary(res, 'GEOD_USDT')
        self.assertEqual(x['cross_check']['agreement'], 'mismatch')
        self.assertGreater(x['cross_check']['volume_deviation_pct'], 1.0)

    def test_missing_candle_is_not_applicable(self):
        res = {'cut': self.cut, 'pages': self.pages(),
               'candle': {'fetched_at': self.cut, 'http_status': 200, 'data': []}}
        x = closed_4h_window_summary(res, 'GEOD_USDT')
        self.assertFalse(x['cross_check']['aligned'])
        self.assertFalse(x['cross_check']['applicable'])
        self.assertIn('must not be reported as a closed 4h window',
                      x['cross_check']['reason'])

    def test_rolling_window_is_not_labelled_closed(self):
        x = window_trades_summary(self.pages(), 'GEOD_USDT', 14400,
                                  self.cut - 14400, self.cut, 12)
        self.assertNotIn('window_kind', x)
        self.assertFalse(x['absorb_eligible'])


class TestWindowCoverageUnits(unittest.TestCase):
    def setUp(self):
        self._limit = collect.TRADE_PAGE_LIMIT
        collect.TRADE_PAGE_LIMIT = 2

    def tearDown(self):
        collect.TRADE_PAGE_LIMIT = self._limit

    def test_no_seconds_ratio_and_explicit_pagination(self):
        rows = [window_row(1, 'buy', 0.2, 10, 900000)]
        x = window_trades_summary([window_page(rows)], 'GEOD_USDT', 3600, 0, 1000, 12)
        self.assertNotIn('pct', x)
        self.assertEqual(x['coverage_metric'], 'trades_count_and_pagination')
        self.assertEqual(x['trades_count'], 1)
        self.assertTrue(x['pagination']['complete'])
        self.assertFalse(x['pagination']['truncated'])
        self.assertEqual(x['pagination']['page_limit'], 2)

    def test_truncated_window_marks_pagination_incomplete(self):
        rows = [window_row(i, 'buy', 0.2, 1, 900000 + i) for i in (1, 2)]
        pages = [window_page(rows) for _ in range(12)]
        x = window_trades_summary(pages, 'GEOD_USDT', 3600, 0, 1000, 12)
        self.assertEqual(x['status'], 'truncated')
        self.assertFalse(x['pagination']['complete'])
        self.assertTrue(x['pagination']['last_page_full'])


class TestLiquidity(unittest.TestCase):
    def bars(self, count, zero):
        return {'count': count, 'zero_volume_count': zero}

    def test_half_zero_bars_is_elevated_liquidity_risk(self):
        x = liquidity_block(self.bars(99, 50), {'status': 'ok'})
        self.assertTrue(x['liquidity_risk'])
        self.assertEqual(x['risk_label'], 'elevated')
        self.assertAlmostEqual(x['zero_volume_15m_ratio'], 0.5051, places=4)
        self.assertFalse(x['accumulation_signal'])
        self.assertIn('not shrinking-volume accumulation', x['interpretation'])

    def test_zero_trade_window_is_high_risk(self):
        x = liquidity_block(self.bars(99, 0), {'status': 'zero_trades_in_window'})
        self.assertEqual(x['risk_label'], 'high')
        self.assertTrue(x['zero_trade_15m_window'])
        self.assertFalse(x['accumulation_signal'])

    def test_third_of_bars_zero_is_normal(self):
        x = liquidity_block(self.bars(99, 36), {'status': 'ok'})
        self.assertFalse(x['liquidity_risk'])
        self.assertEqual(x['risk_label'], 'normal')
        self.assertAlmostEqual(x['zero_volume_15m_ratio'], 0.3636, places=4)


if __name__ == '__main__':
    unittest.main(verbosity=2)
