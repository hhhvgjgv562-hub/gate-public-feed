"""Local unit tests for the read-only Gate public market collector."""
import json
import unittest

from collect import (book_summary, candle_summary, impact, sha256_file,
                     trade_summary)


def book_payload(current=1000000, update=999000,
                 bids=(('0.18853', '10000'),), asks=(('0.18869', '10000'),)):
    return {'fetched_at': 1001,
            'data': {'current': current, 'update': update,
                     'bids': [list(x) for x in bids],
                     'asks': [list(x) for x in asks]}}


class TestBook(unittest.TestCase):
    def test_ok_and_spread(self):
        x = book_summary(book_payload(), 'GEOD_USDT')
        self.assertEqual(x['status'], 'ok')
        self.assertEqual(x['quality_flags'], [])
        self.assertTrue(x['fresh_at_capture'])
        self.assertAlmostEqual(x['spread_pct'], 0.0848311330, places=5)
        self.assertAlmostEqual(x['mid'], 0.18861, places=10)
        self.assertIsNotNone(x['impact']['1500']['buy'])
        self.assertTrue(x['impact']['1500']['buy']['full_fill'])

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


def trade_rows():
    return {'fetched_at': 101, 'data': [
        {'id': '1', 'currency_pair': 'GEOD_USDT', 'side': 'buy',
         'price': '0.2', 'amount': '100', 'create_time_ms': '100000'},
        {'id': '2', 'currency_pair': 'GEOD_USDT', 'side': 'sell',
         'price': '0.2', 'amount': '20', 'create_time_ms': '100100'},
        {'id': '2', 'currency_pair': 'GEOD_USDT', 'side': 'sell',
         'price': '0.2', 'amount': '20', 'create_time_ms': '100100'},
    ]}


class TestTrades(unittest.TestCase):
    def test_net_and_dedup(self):
        x = trade_summary(trade_rows(), 'GEOD_USDT')
        self.assertEqual(x['count'], 2)
        self.assertAlmostEqual(x['buy_usdt'], 20.0, places=6)
        self.assertAlmostEqual(x['sell_usdt'], 4.0, places=6)
        self.assertAlmostEqual(x['net_usdt'], 16.0, places=6)
        self.assertEqual(x['status'], 'ok')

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


class TestCandles(unittest.TestCase):
    def bars(self):
        return {'fetched_at': 1850, 'data': [
            ['0', '10', '0.2', '0.21', '0.19', '0.2', '50', 'true'],
            ['900', '0', '0.2', '0.2', '0.2', '0.2', '0', 'true'],
            ['1800', '10', '0.2', '0.2', '0.2', '0.2', '50', 'false'],
        ]}

    def test_unclosed_bar_dropped(self):
        x = candle_summary(self.bars(), 900, 100)
        self.assertEqual(x['count'], 2)
        self.assertEqual(x['dropped']['unclosed'], 1)
        self.assertTrue(x['continuity']['ok'])
        self.assertEqual(x['zero_volume_count'], 1)
        self.assertAlmostEqual(x['quote_volume_total'], 10.0, places=8)

    def test_short_series_flagged(self):
        x = candle_summary(self.bars(), 900, 100)
        self.assertEqual(x['status'], 'incomplete')
        self.assertIn('shorter_than_requested', x['quality_flags'])

    def test_gap_detected(self):
        r = {'fetched_at': 4000, 'data': [
            ['0', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
            ['900', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
            ['2700', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
        ]}
        x = candle_summary(r, 900, 3)
        self.assertFalse(x['continuity']['ok'])
        self.assertEqual(x['continuity']['gaps'][0]['missing_bars'], 1)
        self.assertIn('gap_in_series', x['quality_flags'])

    def test_ohlc_violation_rejected(self):
        r = {'fetched_at': 4000, 'data': [
            ['0', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
            ['900', '10', '0.2', '0.2', '0.25', '0.2', '50', 'true'],
        ]}
        x = candle_summary(r, 900, 2)
        self.assertEqual(x['count'], 1)
        self.assertEqual(x['dropped']['ohlc_invalid'], 1)
        self.assertIn('rows_rejected', x['quality_flags'])

    def test_all_unclosed_raises(self):
        r = {'fetched_at': 1850, 'data': [
            ['1800', '10', '0.2', '0.2', '0.2', '0.2', '50', 'false']]}
        with self.assertRaises(ValueError):
            candle_summary(r, 900, 100)

    def test_misaligned_dropped(self):
        r = {'fetched_at': 4000, 'data': [
            ['0', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
            ['1000', '10', '0.2', '0.2', '0.2', '0.2', '50', 'true'],
        ]}
        x = candle_summary(r, 900, 2)
        self.assertEqual(x['count'], 1)
        self.assertEqual(x['dropped']['misaligned'], 1)

    def test_15m_truncated_to_32_bars(self):
        rows = [[str(i * 900), '1', '0.2', '0.2', '0.2', '0.2', '5', 'true']
                for i in range(40)]
        x = candle_summary({'fetched_at': 40 * 900, 'data': rows}, 900, 100)
        self.assertEqual(len(x['bars']), 32)
        self.assertEqual(x['bars_omitted'], x['count'] - 32)


class TestManifest(unittest.TestCase):
    def test_sha256_of_known_bytes(self):
        import tempfile, os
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


if __name__ == '__main__':
    unittest.main(verbosity=2)
