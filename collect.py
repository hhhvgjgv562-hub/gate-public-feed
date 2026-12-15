"""Read-only Gate public market collector (R10).

Only public spot market endpoints are touched. No API key, no secret, no
account, no wallet and no trading endpoint is used or required.

Datasets per pair (all public GET):
  pair_info   -> trade_status / precision (trade status is not assumed)
  ticker      -> independent ticker; Gate returns no source timestamp, so its
                 freshness is *unknown* and the HTTP fetch time is never used
  book        -> order book, per-side level accounting, 250..2500 USDT impact
  trades      -> rolling latest prints with cross-run id de-duplication
  trades_15m  -> fixed 15 minute window, paginated, full-window aggregate
  trades_1h   -> fixed 1 hour window, paginated, full-window aggregate
  trades_4h   -> fixed 4 hour window, paginated, full-window aggregate
  15m / 1h / 1d -> closed candles, no summary truncation, continuity checked
"""
import concurrent.futures
import datetime
import hashlib
import json
import math
import os
import pathlib
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = 'https://api.gateio.ws/api/v4/spot/'
HOST = 'api.gateio.ws'
PAIRS = ('GEOD_USDT', 'DBR_USDT')
SCHEMA = 4
OUT = pathlib.Path('data')
RAW = pathlib.Path('raw')
TRADE_STATE = OUT / 'trade_state.json'
TRADE_STATE_MAX_IDS = 4000

# Staleness is judged at collection time against the real timestamps returned by Gate,
# never against a constant. None means the dataset exposes no source timestamp at all.
STALE_THRESHOLDS_S = {
    'book': 600,
    'ticker': None,
    'trades': 600,
    'trades_15m': 600,
    'trades_1h': 600,
    'trades_4h': 600,
    '15m': 1800,
    '1h': 7200,
    '1d': 172800,
}

STEP = {'15m': 900, '1h': 3600, '1d': 86400}

# requested limit -> minimum number of continuous closed bars required
CANDLE_SPECS = {
    '15m': {'limit': 100, 'required_min': 96},
    '1h': {'limit': 197, 'required_min': 192},
    '1d': {'limit': 65, 'required_min': 48},
}

BOOK_LIMIT = 100
IMPACT_NOTIONALS = (250, 450, 500, 1000, 1500, 2500)
TRADE_PAGE_LIMIT = 1000
TRADE_MAX_PAGES = 12
TRADE_WINDOWS = {'trades_15m': 900, 'trades_1h': 3600, 'trades_4h': 14400}
WINDOW_KEYS = tuple(TRADE_WINDOWS) + ('trades_4h_closed',)
LIQUIDITY_RISK_ZERO_RATIO = 0.5

SPECS = {
    'pair_info': ('currency_pairs', None),
    'ticker': ('tickers', {}),
    'book': ('order_book', {'limit': BOOK_LIMIT}),
    'trades': ('trades', {'limit': 100}),
}
ORDER = ('pair_info', 'ticker', 'book', 'trades', 'trades_15m', 'trades_1h',
         'trades_4h', 'trades_4h_closed', '15m', '1h', '1d')
DATASET_REQUESTS = len(ORDER) - len(TRADE_WINDOWS)  # fixed single-shot requests
FAST_MOVE_LIMIT_S = 600
CLOCK_SKEW_TOLERANCE_S = 2


def utc(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).isoformat(
        timespec='milliseconds').replace('+00:00', 'Z')


def _finite(*vals):
    for v in vals:
        if not isinstance(v, (int, float)) or not math.isfinite(v):
            return False
    return True


def request(endpoint, params):
    """Perform one public GET. Always returns a record, never raises."""
    url = BASE + endpoint + '?' + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={
        'User-Agent': 'gate-public-feed/2.0 (read-only public market data)',
        'Accept': 'application/json',
    })
    rec = {'url': url, 'endpoint': endpoint, 'params': params,
           'requested_at': time.time()}
    rec['requested_utc'] = utc(rec['requested_at'])
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            body = resp.read()
            rec['http_status'] = resp.status
            rec['content_type'] = resp.headers.get('Content-Type', '')
        rec['fetched_at'] = time.time()
        rec['bytes'] = len(body)
        rec['data'] = json.loads(body.decode('utf-8'))
    except urllib.error.HTTPError as e:
        rec['http_status'] = e.code
        rec['fetched_at'] = time.time()
        rec['error'] = 'HTTP %s' % e.code
        try:
            rec['error_detail'] = e.read()[:400].decode('utf-8', 'replace')
        except Exception:  # noqa: BLE001
            rec['error_detail'] = ''
    except urllib.error.URLError as e:
        rec['http_status'] = None
        rec['fetched_at'] = time.time()
        rec['error'] = 'URLError: %s' % (e.reason,)
    except Exception as e:  # noqa: BLE001 - one endpoint must never kill the run
        rec['http_status'] = None
        rec['fetched_at'] = time.time()
        rec['error'] = '%s: %s' % (type(e).__name__, e)
    rec['fetched_utc'] = utc(rec['fetched_at'])
    rec['latency_ms'] = round((rec['fetched_at'] - rec['requested_at']) * 1000, 1)
    return rec


def impact(rows, mid, usdt, side):
    """Walk the book for a USDT notional. side='buy' eats asks, 'sell' hits bids."""
    if usdt <= 0 or mid <= 0:
        raise ValueError('non-positive impact input')
    buy = side == 'buy'
    remaining = float(usdt) if buy else float(usdt) / mid
    start = remaining
    quote = 0.0
    base = 0.0
    used = 0
    for level in rows:
        p = float(level[0])
        n = float(level[1])
        if not _finite(p, n) or p <= 0 or n < 0:
            raise ValueError('invalid book level')
        if n == 0 or remaining <= 0:
            continue
        if buy:
            take = n if n * p <= remaining else remaining / p
        else:
            take = n if n <= remaining else remaining
        quote += take * p
        base += take
        remaining = remaining - (take * p if buy else take)
        used += 1
        if remaining <= start * 1e-12:
            remaining = 0.0
            break
    if base <= 0:
        return None
    vwap = quote / base
    return {
        'vwap': round(vwap, 10),
        'impact_pct': round(abs(vwap / mid - 1) * 100, 6),
        'notional_usdt': round(quote, 6),
        'base_filled': round(base, 8),
        'filled_pct': round(min(1.0, (start - remaining) / start) * 100, 4),
        'full_fill': remaining <= start * 1e-12,
        'levels_used': used,
    }


def pair_info_summary(r, pair):
    d = r.get('data')
    if not isinstance(d, dict):
        raise ValueError('currency_pairs payload is not an object')
    if d.get('id') != pair:
        raise ValueError('pair identity mismatch: %r' % (d.get('id'),))
    status = d.get('trade_status')
    return {
        'status': 'ok',
        'freshness': 'unknown',
        'stale_threshold_s': None,
        'quality_flags': [] if status == 'tradable' else ['not_tradable'],
        'pair_verified': pair,
        'trade_status': status,
        'buy_start': d.get('buy_start'),
        'sell_start': d.get('sell_start'),
        'min_quote_amount': d.get('min_quote_amount'),
        'amount_precision': d.get('amount_precision'),
        'precision': d.get('precision'),
        'source_time': None,
        'source_epoch_s': None,
        'note': 'trade_status comes from the exchange pair record, not assumed',
    }


def ticker_summary(r, pair):
    d = r.get('data')
    if not isinstance(d, list) or not d:
        raise ValueError('tickers payload is not a non-empty list')
    row = None
    for x in d:
        if isinstance(x, dict) and x.get('currency_pair') == pair:
            row = x
            break
    if row is None:
        raise ValueError('ticker for %s not present in payload' % pair)
    last = float(row['last'])
    ask = float(row['lowest_ask'])
    bid = float(row['highest_bid'])
    qv = float(row['quote_volume'])
    bv = float(row['base_volume'])
    if not _finite(last, ask, bid, qv, bv) or last <= 0 or ask <= 0 or bid <= 0:
        raise ValueError('ticker numeric fields invalid')
    if bid > ask:
        raise ValueError('ticker crossed bid/ask')
    ts_fields = sorted(k for k in row if 'time' in k.lower() or k.lower().endswith('_ts'))
    return {
        'status': 'ok',
        'freshness': 'unknown',
        'stale_threshold_s': None,
        'quality_flags': [] if not ts_fields else ['unexpected_timestamp_field'],
        'pair_verified': pair,
        'last': last,
        'lowest_ask': ask,
        'highest_bid': bid,
        'spread_pct': round((ask - bid) / ((ask + bid) / 2) * 100, 6),
        'quote_volume_24h': qv,
        'base_volume_24h': bv,
        'change_percentage_24h': row.get('change_percentage'),
        'high_24h': row.get('high_24h'),
        'low_24h': row.get('low_24h'),
        'source_time': None,
        'source_epoch_s': None,
        'freshness_known': False,
        'freshness_note': ('Gate spot tickers expose no source timestamp; HTTP fetch time '
                           'is not a substitute, so freshness stays unknown'),
    }


def book_summary(r, pair):
    d = r.get('data')
    if not isinstance(d, dict):
        raise ValueError('order book payload is not an object')
    for key in ('current', 'update', 'bids', 'asks'):
        if key not in d:
            raise ValueError('order book payload missing %r' % key)
    ts = int(d['current']) / 1000.0
    updated = int(d['update']) / 1000.0
    if ts <= 0 or updated <= 0:
        raise ValueError('order book timestamps invalid')
    bids = [[float(x[0]), float(x[1])] for x in d['bids']]
    asks = [[float(x[0]), float(x[1])] for x in d['asks']]
    if not bids or not asks:
        raise ValueError('empty book side')
    if bids[0][0] >= asks[0][0]:
        raise ValueError('crossed book')
    if any(x[0] < y[0] for x, y in zip(bids, bids[1:])):
        raise ValueError('bids not sorted descending')
    if any(x[0] > y[0] for x, y in zip(asks, asks[1:])):
        raise ValueError('asks not sorted ascending')
    if any(not _finite(p, n) or p <= 0 or n < 0 for p, n in bids + asks):
        raise ValueError('invalid book level')
    bid, ask = bids[0][0], asks[0][0]
    mid = (bid + ask) / 2
    age = r['fetched_at'] - ts
    lag = ts - updated
    depth = {}
    for pct in (1, 2):
        low = mid * (1 - pct / 100.0)
        high = mid * (1 + pct / 100.0)
        near_bids = [x for x in bids if x[0] >= low]
        near_asks = [x for x in asks if x[0] <= high]
        depth[str(pct)] = {
            'bid_usdt': round(sum(p * n for p, n in near_bids), 6),
            'ask_usdt': round(sum(p * n for p, n in near_asks), 6),
            'bid_base': round(sum(n for _, n in near_bids), 8),
            'ask_base': round(sum(n for _, n in near_asks), 8),
            'bid_levels': len(near_bids),
            'ask_levels': len(near_asks),
        }
    flags = []
    if not (-5 <= age <= FAST_MOVE_LIMIT_S):
        flags.append('stale_capture_clock')
    if not (-5 <= lag <= FAST_MOVE_LIMIT_S):
        flags.append('stale_book_update')
    if len(bids) < len(d['bids']) or len(asks) < len(d['asks']):
        flags.append('level_count_mismatch')
    # Gate serves at most BOOK_LIMIT levels per side. Fewer returned levels are the
    # exchange's real book depth for that side, not a client-side truncation, so they
    # are recorded as market facts instead of data-quality failures.
    bids_short = max(0, BOOK_LIMIT - len(bids))
    asks_short = max(0, BOOK_LIMIT - len(asks))
    market_flags = []
    if bids_short or asks_short:
        market_flags.append('thin_book_side')
    returning = {'bids': len(bids), 'asks': len(asks)}
    truncated = max(returning['bids'], returning['asks']) >= BOOK_LIMIT
    return {
        'status': 'ok',
        'freshness': 'fresh' if not flags else 'stale',
        'stale_threshold_s': STALE_THRESHOLDS_S['book'],
        'quality_flags': flags,
        'market_flags': market_flags,
        'book_depth_status': 'thin' if market_flags else 'full_depth_within_limit',
        'pair_verified': pair,
        'source_time': utc(ts),
        'source_epoch_s': round(ts, 3),
        'last_book_update': utc(updated),
        'source_age_s': round(age, 3),
        'update_lag_s': round(lag, 3),
        'fresh_at_capture': not flags,
        'requested_levels': BOOK_LIMIT,
        'levels': returning,
        'level_coverage': {
            'bids_pct': round(min(1.0, len(bids) / BOOK_LIMIT) * 100, 2),
            'asks_pct': round(min(1.0, len(asks) / BOOK_LIMIT) * 100, 2),
            'complete': len(bids) >= BOOK_LIMIT and len(asks) >= BOOK_LIMIT,
            'missing_bids': bids_short,
            'missing_asks': asks_short,
        },
        'thin_side': ('bids' if bids_short and not asks_short else
                      'asks' if asks_short and not bids_short else
                      'both' if bids_short and asks_short else None),
        'depth_truncated': truncated,
        'truncation_note': ('at least one side returned the full %d-level limit, so deeper '
                            'levels beyond the limit are unknown' % BOOK_LIMIT)
                           if truncated else 'no side hit the level limit',
        'bid': bid,
        'ask': ask,
        'mid': mid,
        'spread_abs': round(ask - bid, 10),
        'spread_pct': round((ask - bid) / mid * 100, 6),
        'book_total_usdt': {
            'bids': round(sum(p * n for p, n in bids), 6),
            'asks': round(sum(p * n for p, n in asks), 6),
        },
        'depth_usdt': depth,
        'impact_notionals_usdt': list(IMPACT_NOTIONALS),
        'impact': {
            str(u): {'buy': impact(asks, mid, u, 'buy'),
                     'sell': impact(bids, mid, u, 'sell')}
            for u in IMPACT_NOTIONALS
        },
    }


def _parse_trade(x, pair, fetched_at, index):
    """Validate one Gate trade row. Returns a dict or raises ValueError."""
    if not isinstance(x, dict):
        raise ValueError('trade row #%d is not an object' % index)
    if x.get('currency_pair') != pair:
        raise ValueError('trade identity mismatch: %r' % (x.get('currency_pair'),))
    side = x.get('side')
    if side not in ('buy', 'sell'):
        raise ValueError('unknown taker side %r' % (side,))
    tid = x.get('id')
    if tid in (None, ''):
        raise ValueError('trade without id')
    ms = x.get('create_time_ms')
    if ms in (None, ''):
        t = float(x['create_time'])
    else:
        t = float(ms) / 1000.0
    p = float(x['price'])
    q = float(x['amount'])
    if not _finite(t, p, q) or p <= 0 or q <= 0:
        raise ValueError('trade numeric fields invalid')
    if t > fetched_at + 5:
        raise ValueError('trade timestamp in the future')
    return {'id': str(tid), 'side': side, 'price': p, 'amount': q,
            'quote': p * q, 'time': t}


def trade_summary(r, pair, seen_ids=None):
    """Rolling latest-prints view with cross-run de-duplication."""
    d = r.get('data')
    if not isinstance(d, list):
        raise ValueError('trades payload is not a list')
    seen_ids = set(seen_ids or ())
    rows = []
    new_ids = []
    seen = set()
    counters = {'malformed': 0, 'unknown_side': 0, 'duplicate_id': 0,
                'cross_run_duplicate': 0}
    for i, x in enumerate(d):
        try:
            row = _parse_trade(x, pair, r['fetched_at'], i)
        except ValueError as e:
            key = 'unknown_side' if 'taker side' in str(e) else 'malformed'
            counters[key] += 1
            continue
        if row['id'] in seen:
            counters['duplicate_id'] += 1
            continue
        seen.add(row['id'])
        if row['id'] in seen_ids:
            counters['cross_run_duplicate'] += 1
            continue
        rows.append(row)
        new_ids.append(row['id'])
    if not rows:
        if counters['cross_run_duplicate'] and len(d) == counters['cross_run_duplicate']:
            return {
                'status': 'no_new_trades',
                'freshness': 'unknown',
                'stale_threshold_s': STALE_THRESHOLDS_S['trades'],
                'quality_flags': ['no_new_trades_since_last_run'],
                'pair_verified': pair,
                'source_time': None,
                'source_epoch_s': None,
                'requested_limit': SPECS['trades'][1]['limit'],
                'returned_rows': len(d),
                'count': 0,
                'new_count': 0,
                'dropped': counters,
                '_new_ids': [],
                'note': 'every returned print was already counted in an earlier run',
            }
        raise ValueError('no usable trades (%s)' % json.dumps(counters, sort_keys=True))
    rows.sort(key=lambda z: (z['time'], z['quote']))
    buy = sum(z['quote'] for z in rows if z['side'] == 'buy')
    sell = sum(z['quote'] for z in rows if z['side'] == 'sell')
    total = buy + sell
    age = r['fetched_at'] - rows[-1]['time']
    flags = []
    if counters['unknown_side']:
        flags.append('unknown_side_dropped')
    if counters['malformed']:
        flags.append('malformed_trade_dropped')
    if counters['duplicate_id']:
        flags.append('duplicate_id_dropped')
    if age > STALE_THRESHOLDS_S['trades']:
        flags.append('stale_last_trade')
    return {
        'status': 'ok',
        'freshness': 'fresh' if not flags else 'stale',
        'stale_threshold_s': STALE_THRESHOLDS_S['trades'],
        'quality_flags': flags,
        'pair_verified': pair,
        'source_time': utc(rows[-1]['time']),
        'source_epoch_s': round(rows[-1]['time'], 3),
        'requested_limit': SPECS['trades'][1]['limit'],
        'returned_rows': len(d),
        'count': len(rows),
        'new_count': len(rows),
        'dropped': counters,
        'cross_run_duplicates_excluded': counters['cross_run_duplicate'],
        'first_trade': utc(rows[0]['time']),
        'last_trade': utc(rows[-1]['time']),
        'last_trade_age_s': round(age, 3),
        'window_seconds': round(rows[-1]['time'] - rows[0]['time'], 3),
        'buy_usdt': round(buy, 6),
        'sell_usdt': round(sell, 6),
        'net_usdt': round(buy - sell, 6),
        'total_usdt': round(total, 6),
        'buy_share_pct': round(buy / total * 100, 4) if total else None,
        'sell_share_pct': round(sell / total * 100, 4) if total else None,
        'vwap': round(sum(z['price'] * z['amount'] for z in rows) / sum(z['amount'] for z in rows), 10),
        'max_trade_usdt': round(max(z['quote'] for z in rows), 6),
        '_new_ids': new_ids,
        'scope': 'latest %d prints only; not a fixed window' % SPECS['trades'][1]['limit'],
        'aggregation': 'cross_run_deduped_increment',
        'note': ('taker-side aggregate over %d newly seen prints (cross-run duplicates '
                 'excluded: %d); not a persistent-flow or absorption signal'
                 % (len(rows), counters['cross_run_duplicate'])),
    }


def window_trades_summary(pages, pair, window_s, from_ts, to_ts, max_pages):
    """Aggregate one fixed, explicitly bounded window across paginated pages.

    Window aggregation is kept separate from the cross-run de-duplicated
    incremental view: every in-window print counts once here.
    """
    rows = []
    seen = set()
    counters = {'malformed': 0, 'unknown_side': 0, 'duplicate_id': 0,
                'out_of_window': 0, 'pages': 0, 'rows_returned': 0}
    http_ok = True
    errors = []
    truncated = False
    last_page_full = False
    for rec in pages:
        if 'error' in rec:
            http_ok = False
            errors.append(rec['error'])
            continue
        counters['pages'] += 1
        data = rec.get('data')
        if not isinstance(data, list):
            errors.append('page payload is not a list')
            http_ok = False
            continue
        counters['rows_returned'] += len(data)
        last_page_full = len(data) >= TRADE_PAGE_LIMIT
        for i, x in enumerate(data):
            try:
                row = _parse_trade(x, pair, rec['fetched_at'], i)
            except ValueError as e:
                key = 'unknown_side' if 'taker side' in str(e) else 'malformed'
                counters[key] += 1
                continue
            if row['time'] < from_ts - CLOCK_SKEW_TOLERANCE_S or row['time'] > to_ts + CLOCK_SKEW_TOLERANCE_S:
                counters['out_of_window'] += 1
                continue
            if row['id'] in seen:
                counters['duplicate_id'] += 1
                continue
            seen.add(row['id'])
            rows.append(row)
    if len(pages) >= max_pages and last_page_full:
        truncated = True
    base = {
        'pair_verified': pair,
        'window': {'from_utc': utc(from_ts), 'to_utc': utc(to_ts),
                   'seconds': window_s},
        'pagination': {'page_limit': TRADE_PAGE_LIMIT,
                       'pages_fetched': counters['pages'],
                       'rows_returned': counters['rows_returned'],
                       'last_page_full': last_page_full,
                       'truncated': truncated,
                       'complete': (not truncated) and http_ok},
        'coverage_metric': 'trades_count_and_pagination',
        'trades_count': len(rows),
        'window_from_epoch_s': float(from_ts),
        'window_to_epoch_s': float(to_ts),
        'requested_page_limit': TRADE_PAGE_LIMIT,
        'max_pages': max_pages,
        'page_count': counters['pages'],
        'returned_rows': counters['rows_returned'],
        'dropped': {k: v for k, v in counters.items()
                    if k not in ('pages', 'rows_returned')},
        'unique_ids': len(rows),
        'aggregation': 'fixed_window_full_coverage',
        'scope': 'single exchange (Gate spot) taker-side window aggregate',
        'absorb_eligible': False,
    }
    if errors and not rows:
        return dict(base, status='error', freshness='unknown',
                    stale_threshold_s=STALE_THRESHOLDS_S.get('trades'),
                    quality_flags=['window_request_failed'],
                    http_ok=False, errors=errors, count=0,
                    source_time=None, source_epoch_s=None,
                    note='window could not be covered; no numbers reported')
    if truncated:
        return dict(base, status='truncated', freshness='unknown',
                    stale_threshold_s=STALE_THRESHOLDS_S.get('trades'),
                    quality_flags=['pagination_truncated'],
                    http_ok=http_ok, errors=errors, count=len(rows),
                    source_time=utc(rows[-1]['time']) if rows else None,
                    source_epoch_s=round(rows[-1]['time'], 3) if rows else None,
                    note=('hit the page cap with a full last page; the window is not '
                          'fully covered and the totals are a lower bound'))
    if not rows:
        return dict(base, status='zero_trades_in_window', freshness='unknown',
                    stale_threshold_s=STALE_THRESHOLDS_S.get('trades'),
                    quality_flags=[],
                    market_flags=['zero_trades_in_covered_window'],
                    http_ok=http_ok, errors=errors, count=0,
                    source_time=None, source_epoch_s=None,
                    note=('API returned no prints inside the window; recorded as a real '
                          'zero-trade window, not as a system failure and not as 0 flow'))
    rows.sort(key=lambda z: (z['time'], z['quote']))
    buy = sum(z['quote'] for z in rows if z['side'] == 'buy')
    sell = sum(z['quote'] for z in rows if z['side'] == 'sell')
    total = buy + sell
    first_t = rows[0]['time']
    last_t = rows[-1]['time']
    age = max(0.0, time.time() - last_t)
    flags = []
    if counters['malformed']:
        flags.append('malformed_trade_dropped')
    if counters['unknown_side']:
        flags.append('unknown_side_dropped')
    if counters['duplicate_id']:
        flags.append('duplicate_id_dropped')
    if counters['out_of_window']:
        flags.append('out_of_window_dropped')
    if age > STALE_THRESHOLDS_S['trades']:
        flags.append('stale_last_trade')
    coverage_pct = round(min(1.0, (last_t - first_t) / window_s) * 100, 2)
    return dict(base, status='ok',
                freshness='fresh' if not flags else 'stale',
                stale_threshold_s=STALE_THRESHOLDS_S['trades'],
                quality_flags=flags,
                http_ok=http_ok,
                errors=errors,
                source_time=utc(last_t),
                source_epoch_s=round(last_t, 3),
                count=len(rows),
                first_trade=utc(first_t),
                last_trade=utc(last_t),
                last_trade_age_s=round(age, 3),
                observed_span_s=round(last_t - first_t, 3),
                observed_span_pct=coverage_pct,
                buy_usdt=round(buy, 6),
                sell_usdt=round(sell, 6),
                net_usdt=round(buy - sell, 6),
                total_usdt=round(total, 6),
                buy_share_pct=round(buy / total * 100, 4) if total else None,
                sell_share_pct=round(sell / total * 100, 4) if total else None,
                vwap=round(sum(z['price'] * z['amount'] for z in rows) / sum(z['amount'] for z in rows), 10),
                max_trade_usdt=round(max(z['quote'] for z in rows), 6),
                ids_unique_pct=round(len(seen) / max(1, len(seen) + counters['duplicate_id']) * 100, 4),
                note=('fixed %ds window, %d unique prints; single-exchange taker-side '
                      'aggregate only, never treated as market-wide absorption'
                      % (window_s, len(rows))))


def closed_4h_window_summary(res, pair):
    """Fixed window that ends exactly on a closed UTC 4h boundary.

    The rolling 4h window ends at request time, so it is not the same thing as a
    closed 4h candle. This summary fetches the same-range closed candle and
    cross-checks the trade quote volume against it; a mismatch is reported as
    not applicable instead of being treated as a closed 4h signal.
    """
    pages = res.get('pages') or []
    cut = int(res['cut'])
    start = cut - 14400
    out = window_trades_summary(pages, pair, 14400, start, cut, TRADE_MAX_PAGES)
    out['window_kind'] = 'closed_utc_4h'
    out['cut_utc'] = utc(cut)
    out['window_label'] = '%s..%s (closed UTC 4h)' % (utc(start), utc(cut))
    out['rolling_counterpart'] = 'trades_4h'
    out['absorb_eligible'] = False
    out['accumulation_signal'] = False
    # A closed 4h window is up to 4h old by construction; freshness is judged on the
    # same two-bar tolerance used for candles, not on the 600s rolling-print rule.
    out['stale_threshold_s'] = 2 * 14400
    age = out.get('last_trade_age_s')
    if age is not None:
        out['freshness'] = 'fresh' if age <= 2 * 14400 else 'stale'
    out['temporal_note'] = ('closed window, not real-time; measured from the window end '
                            '(%s), never from the request time' % utc(cut))
    candle = res.get('candle') or {}
    rows = candle.get('data') if isinstance(candle.get('data'), list) else []
    bar = None
    for row in rows:
        try:
            if int(row[0]) == start and str(row[7]).strip().lower() == 'true':
                bar = row
        except (TypeError, ValueError, IndexError):
            continue
    if bar is None:
        out['cross_check'] = {
            'aligned': False,
            'reason': ('no closed 4h candle starting at %s; the rolling window must not '
                       'be reported as a closed 4h window' % utc(start)),
            'applicable': False,
        }
        return out
    try:
        candle_quote = float(bar[1])
        candle_base = float(bar[6])
    except (TypeError, ValueError):
        candle_quote = candle_base = None
    total = out.get('total_usdt') or 0.0
    dev = None
    if candle_quote and candle_quote > 0:
        dev = abs(total - candle_quote) / candle_quote * 100
    out['cross_check'] = {
        'aligned': True,
        'applicable': True,
        'candle_open_utc': utc(start),
        'candle_close_utc': utc(cut),
        'candle_quote_volume': candle_quote,
        'candle_base_volume': candle_base,
        'trades_quote_volume': round(total, 6),
        'volume_deviation_pct': round(dev, 4) if dev is not None else None,
        'agreement': ('match' if dev is not None and dev <= 1.0 else
                      'mismatch' if dev is not None else 'unknown'),
        'note': ('trade window and candle cover the same closed 4h range; a mismatch '
                 'means the two sources disagree and neither may be used as a closed '
                 '4h volume figure'),
    }
    return out


def liquidity_block(slot_15m, slot_window_15m):
    """Treat zero-volume 15m bars as a liquidity fact, never as accumulation."""
    closed = slot_15m.get('count') or 0
    zero = slot_15m.get('zero_volume_count')
    ratio = (zero / closed) if (closed and isinstance(zero, int)) else None
    zero_window = slot_window_15m.get('status') == 'zero_trades_in_window'
    risk = bool(zero_window or (ratio is not None and ratio >= LIQUIDITY_RISK_ZERO_RATIO))
    return {
        'closed_15m_bars': closed,
        'zero_volume_15m_bars': zero,
        'zero_volume_15m_ratio': round(ratio, 4) if ratio is not None else None,
        'zero_trade_15m_window': zero_window,
        'liquidity_risk': risk,
        'risk_label': 'high' if zero_window else ('elevated' if risk else 'normal'),
        'threshold_zero_ratio': LIQUIDITY_RISK_ZERO_RATIO,
        'accumulation_signal': False,
        'interpretation': ('half or more of the closed 15m bars have zero volume (or the '
                           'current 15m window has no trades): that is thin or absent '
                           'trading, not shrinking-volume accumulation'),
    }


def candle_summary(r, step, requested_limit, required_min):
    rows = r.get('data')
    if not isinstance(rows, list):
        raise ValueError('candles payload is not a list')
    cut = r['fetched_at']
    closed = []
    dropped = {'unclosed': 0, 'clock_skew': 0, 'malformed': 0,
               'misaligned': 0, 'duplicate': 0, 'ohlc_invalid': 0}
    seen = set()
    for row in rows:
        if not isinstance(row, list) or len(row) < 8:
            dropped['malformed'] += 1
            continue
        try:
            t = int(row[0])
            quote, close, high, low, open_, base = (float(v) for v in row[1:7])
        except (TypeError, ValueError):
            dropped['malformed'] += 1
            continue
        if not _finite(quote, close, high, low, open_, base):
            dropped['malformed'] += 1
            continue
        is_closed = str(row[7]).strip().lower() == 'true'
        if not is_closed:
            dropped['unclosed'] += 1
            continue
        if t + step > cut + CLOCK_SKEW_TOLERANCE_S:
            dropped['clock_skew'] += 1
            continue
        if t % step:
            dropped['misaligned'] += 1
            continue
        if t in seen:
            dropped['duplicate'] += 1
            continue
        if quote < 0 or base < 0 or not (0 < low <= min(open_, close) <= max(open_, close) <= high):
            dropped['ohlc_invalid'] += 1
            continue
        seen.add(t)
        closed.append([t, open_, high, low, close, quote, base])
    if not closed:
        raise ValueError('no closed candles (%s)' % json.dumps(dropped, sort_keys=True))
    closed.sort()
    gaps = [{'from_utc': utc(x[0]), 'to_utc': utc(y[0]),
             'missing_bars': int((y[0] - x[0]) / step) - 1}
            for x, y in zip(closed, closed[1:]) if y[0] - x[0] != step]
    flags = []
    if gaps:
        flags.append('gap_in_series')
    if any(dropped[k] for k in ('malformed', 'misaligned', 'duplicate', 'ohlc_invalid')):
        flags.append('rows_rejected')
    if len(closed) < required_min:
        flags.append('below_required_closed_bars')
    zero_volume = sum(1 for x in closed if x[5] == 0)
    last_close_age = cut - (closed[-1][0] + step)
    return {
        'status': 'ok' if not flags else 'incomplete',
        'freshness': 'fresh' if last_close_age <= 2 * step else 'stale',
        'stale_threshold_s': 2 * step,
        'quality_flags': flags,
        'source_time': utc(closed[-1][0] + step),
        'source_epoch_s': round(closed[-1][0] + step, 3),
        'last_close_age_s': round(last_close_age, 3),
        'closed_only': True,
        'interval_seconds': step,
        'requested_limit': requested_limit,
        'required_closed_min': required_min,
        'returned_rows': len(rows),
        'count': len(closed),
        'expected_closed': max(requested_limit - 1, 1),
        'excluded_unclosed': dropped['unclosed'],
        'dropped': dropped,
        'first_open_utc': utc(closed[0][0]),
        'last_open_utc': utc(closed[-1][0]),
        'last_close_utc': utc(closed[-1][0] + step),
        'continuity': {'ok': not gaps, 'gaps': gaps[:10], 'gap_count': len(gaps),
                       'span_bars': len(closed),
                       'expected_span_bars': int((closed[-1][0] - closed[0][0]) / step) + 1},
        'zero_volume_count': zero_volume,
        'quote_volume_total': round(sum(x[5] for x in closed), 6),
        'base_volume_total': round(sum(x[6] for x in closed), 8),
        'columns': ['open_time', 'open', 'high', 'low', 'close',
                    'quote_volume', 'base_volume'],
        'bars': closed,
    }


def freshness_verdict(age, threshold):
    if age is None or threshold is None:
        return 'unknown'
    return 'stale' if age > threshold else 'fresh'


def dataset_age(slot, now):
    """Recompute true age at read time from the source epoch, never from capture time."""
    epoch = slot.get('source_epoch_s')
    if epoch is None:
        return None
    return max(0.0, now - float(epoch))


def overall_status(slots):
    """Layered verdict: transport, availability, quality and freshness never mask each other.

    A dataset that exposes no source clock cannot be judged fresh. That fact is
    reported as ``ok_with_unknown_freshness`` instead of a plain ``ok`` so it is
    never silently absorbed by an all-green summary; it is also not a data
    failure, so it is not reported as ``degraded``.
    """
    statuses = [s.get('status') for s in slots]
    if not statuses:
        return 'failed'
    if all(s in ('error', 'invalid', 'missing') for s in statuses):
        return 'failed'
    if any(s in ('error', 'invalid', 'missing') for s in statuses):
        return 'partial'
    if any(s in ('incomplete', 'truncated') for s in statuses):
        return 'degraded'
    if any(s == 'no_new_trades' for s in statuses):
        return 'degraded'
    if any(s.get('quality_flags') for s in slots):
        return 'degraded'
    if any(s.get('freshness') == 'stale' for s in slots):
        return 'degraded'
    if any(s.get('freshness') == 'unknown' for s in slots):
        return 'ok_with_unknown_freshness'
    return 'ok'


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as fh:
        for chunk in iter(lambda: fh.read(1 << 16), b''):
            h.update(chunk)
    return h.hexdigest()


def write_manifest(run_id, started_utc):
    files = []
    for root in (OUT, RAW):
        if not root.exists():
            continue
        for p in sorted(root.rglob('*')):
            if not p.is_file() or p.name == 'manifest.json':
                continue
            files.append({'path': p.as_posix(),
                          'bytes': p.stat().st_size,
                          'sha256': sha256_file(p)})
    doc = {
        'schema': 1,
        'run_id': run_id,
        'collector_started_utc': started_utc,
        'generated_utc': utc(time.time()),
        'algorithm': 'sha256',
        'note': 'manifest.json 不登记自身；其余 data/ 与 raw/ 文件全部登记',
        'files': files,
    }
    (OUT / 'manifest.json').write_text(
        json.dumps(doc, ensure_ascii=False, indent=1), encoding='utf-8')
    return doc


def trigger_meta():
    """Capture how this run was started so schedule evidence can be audited later."""
    meta = {
        'event': os.environ.get('GITHUB_EVENT_NAME') or 'local',
        'run_id': os.environ.get('GITHUB_RUN_ID'),
        'run_attempt': os.environ.get('GITHUB_RUN_ATTEMPT'),
        'workflow': os.environ.get('GITHUB_WORKFLOW'),
        'runner': os.environ.get('RUNNER_NAME'),
        'repository': os.environ.get('GITHUB_REPOSITORY'),
        'schedule_cron': None,
    }
    path = os.environ.get('GITHUB_EVENT_PATH')
    if path:
        try:
            with open(path, encoding='utf-8') as fh:
                payload = json.load(fh)
            if isinstance(payload, dict):
                meta['schedule_cron'] = payload.get('schedule')
                meta['payload_keys'] = sorted(payload)
        except (OSError, ValueError):
            meta['payload_error'] = 'unreadable event payload'
    meta['counts_as_schedule_evidence'] = meta['event'] == 'schedule'
    return meta


def fetch_window(pair, window_s, to_ts=None):
    to_ts = int(time.time()) if to_ts is None else int(to_ts)
    from_ts = to_ts - window_s
    pages = []
    for page in range(1, TRADE_MAX_PAGES + 1):
        rec = request('trades', {'currency_pair': pair, 'from': from_ts, 'to': to_ts,
                                 'limit': TRADE_PAGE_LIMIT, 'page': page})
        pages.append(rec)
        if 'error' in rec:
            break
        data = rec.get('data')
        if not isinstance(data, list) or len(data) < TRADE_PAGE_LIMIT:
            break
    return {'pages': pages, 'window_s': window_s, 'from': from_ts, 'to': to_ts}


def collect():
    OUT.mkdir(exist_ok=True)
    RAW.mkdir(exist_ok=True)
    run_id = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    started = time.time()
    raw_dir = RAW / run_id
    raw_dir.mkdir(parents=True, exist_ok=True)
    summary = {
        'schema': SCHEMA,
        'run_id': run_id,
        'collector_started_utc': utc(started),
        'source': BASE,
        'source_host': HOST,
        'auth': 'none (public endpoints only)',
        'pairs': {p: {} for p in PAIRS},
        'datasets': list(ORDER),
        'request_plan': {
            **{k: {'endpoint': v[0], 'params': v[1]} for k, v in SPECS.items()},
            **{k: {'endpoint': 'trades', 'params': {
                'window_seconds': w, 'limit': TRADE_PAGE_LIMIT,
                'max_pages': TRADE_MAX_PAGES}} for k, w in TRADE_WINDOWS.items()},
            **{k: {'endpoint': 'candlesticks', 'params': {
                'interval': k, 'limit': v['limit'],
                'required_closed_min': v['required_min']}} for k, v in CANDLE_SPECS.items()},
        },
        'requested_datasets': len(ORDER),
        'trigger': trigger_meta(),
        'failures': [],
        'read_hint': ('freshness must be recomputed at read time as now - source_epoch_s; '
                      'do not reuse fresh_at_capture. Run: python collect.py --freshness '
                      'data/latest.json'),
    }

    try:
        trade_state = json.loads(TRADE_STATE.read_text(encoding='utf-8')).get('pairs', {})
    except (OSError, ValueError):
        trade_state = {}

    def fetch(pair, key):
        if key == 'trades_4h_closed':
            cut = int(time.time()) // 14400 * 14400
            res = fetch_window(pair, 14400, to_ts=cut)
            res['cut'] = cut
            res['candle'] = request('candlesticks', {'currency_pair': pair,
                                                     'interval': '4h', 'limit': 3})
            return res
        if key in TRADE_WINDOWS:
            return fetch_window(pair, TRADE_WINDOWS[key])
        if key in CANDLE_SPECS:
            return request('candlesticks', {'currency_pair': pair, 'interval': key,
                                            'limit': CANDLE_SPECS[key]['limit']})
        endpoint, params = SPECS[key]
        if key == 'pair_info':
            return request(endpoint + '/' + pair, {})
        return request(endpoint, dict(params, currency_pair=pair))

    http_requests = [0]
    jobs = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        for p in PAIRS:
            for k in ORDER:
                jobs[pool.submit(fetch, p, k)] = (p, k)
        for fut in concurrent.futures.as_completed(jobs):
            pair, key = jobs[fut]
            slot = summary['pairs'][pair]
            try:
                rec = fut.result()
            except Exception as e:  # noqa: BLE001
                slot[key] = {'status': 'error', 'error': '%s: %s' % (type(e).__name__, e)}
                summary['failures'].append({'pair': pair, 'dataset': key,
                                            'error': slot[key]['error']})
                continue
            if key in WINDOW_KEYS:
                pages = rec['pages']
                http_requests[0] += len(pages) + (1 if key == 'trades_4h_closed' else 0)
                raw_path = raw_dir / ('%s_%s.json' % (pair, key))
                raw_path.write_text(json.dumps(pages, separators=(',', ':')),
                                    encoding='utf-8')
                try:
                    if key == 'trades_4h_closed':
                        val = closed_4h_window_summary(rec, pair)
                    else:
                        val = window_trades_summary(pages, pair, rec['window_s'],
                                                    rec['from'], rec['to'], TRADE_MAX_PAGES)
                except Exception as e:  # noqa: BLE001
                    val = {'status': 'invalid', 'freshness': 'unknown',
                           'error': '%s: %s' % (type(e).__name__, e),
                           'quality_flags': ['window_aggregate_failed'],
                           'count': 0, 'source_epoch_s': None}
                    summary['failures'].append({'pair': pair, 'dataset': key,
                                                'error': val['error'],
                                                'stage': 'validation'})
                first = pages[0] if pages else {}
                slot[key] = {
                    'status': val['status'],
                    'http_status': first.get('http_status'),
                    'url': first.get('url'),
                    'fetched_utc': first.get('fetched_utc'),
                    'latency_ms': first.get('latency_ms'),
                    'raw_file': raw_path.as_posix(),
                    'raw_sha256': sha256_file(raw_path),
                    **val,
                }
                continue

            http_requests[0] += 1
            raw_path = raw_dir / ('%s_%s.json' % (pair, key))
            raw_path.write_text(json.dumps(rec, separators=(',', ':')), encoding='utf-8')
            if 'error' in rec:
                slot[key] = {
                    'status': 'error',
                    'url': rec['url'],
                    'http_status': rec['http_status'],
                    'error': rec['error'],
                    'error_detail': rec.get('error_detail', ''),
                    'latency_ms': rec.get('latency_ms'),
                    'source_epoch_s': None,
                }
                summary['failures'].append({
                    'pair': pair, 'dataset': key, 'url': rec['url'],
                    'http_status': rec['http_status'], 'error': rec['error'],
                    'error_detail': rec.get('error_detail', ''),
                })
                continue
            try:
                if key == 'book':
                    val = book_summary(rec, pair)
                elif key == 'ticker':
                    val = ticker_summary(rec, pair)
                elif key == 'pair_info':
                    val = pair_info_summary(rec, pair)
                elif key == 'trades':
                    val = trade_summary(
                        rec, pair, trade_state.get(pair, {}).get('ids', []))
                    new_ids = val.pop('_new_ids', [])
                    if new_ids:
                        merged = list(trade_state.get(pair, {}).get('ids', [])) + new_ids
                        trade_state[pair] = {'ids': merged[-TRADE_STATE_MAX_IDS:],
                                             'last_run_id': run_id}
                else:
                    spec = CANDLE_SPECS[key]
                    val = candle_summary(rec, STEP[key], spec['limit'],
                                         spec['required_min'])
                slot[key] = {
                    'status': val['status'],
                    'http_status': rec['http_status'],
                    'url': rec['url'],
                    'fetched_utc': rec['fetched_utc'],
                    'latency_ms': rec.get('latency_ms'),
                    'bytes': rec.get('bytes'),
                    'raw_file': raw_path.as_posix(),
                    'raw_sha256': sha256_file(raw_path),
                    **val,
                }
            except Exception as e:  # noqa: BLE001
                slot[key] = {
                    'status': 'invalid',
                    'http_status': rec['http_status'],
                    'url': rec['url'],
                    'fetched_utc': rec.get('fetched_utc'),
                    'raw_file': raw_path.as_posix(),
                    'raw_sha256': sha256_file(raw_path),
                    'error': '%s: %s' % (type(e).__name__, e),
                    'quality_flags': ['validation_failed'],
                    'source_epoch_s': None,
                }
                summary['failures'].append({
                    'pair': pair, 'dataset': key, 'url': rec['url'],
                    'http_status': rec['http_status'],
                    'error': slot[key]['error'], 'stage': 'validation',
                })

    now = time.time()
    all_slots = [(p, k, summary['pairs'][p].get(k, {})) for p in PAIRS for k in ORDER]
    ok = incomplete = erroneous = stale_n = unknown_n = 0
    for _, _, slot in all_slots:
        st = slot.get('status', 'error')
        if st in ('ok', 'no_new_trades', 'zero_trades_in_window'):
            ok += 1
        elif st in ('incomplete', 'truncated'):
            incomplete += 1
        else:
            erroneous += 1
        age = dataset_age(slot, now)
        verdict = freshness_verdict(age, slot.get('stale_threshold_s'))
        slot['freshness_at_read'] = verdict
        slot['age_at_read_s'] = round(age, 3) if age is not None else None
        if verdict == 'stale':
            stale_n += 1
        elif verdict == 'unknown':
            unknown_n += 1
    summary['totals'] = {
        'requested': len(all_slots), 'ok': ok, 'incomplete': incomplete,
        'error': erroneous, 'stale_freshness': stale_n,
        'unknown_freshness': unknown_n,
        'http_requests': http_requests[0],
        'datasets': len(all_slots),
        'datasets_per_pair': len(ORDER),
    }
    summary['all_endpoints_collected'] = erroneous == 0
    summary['liquidity'] = {
        p: liquidity_block(summary['pairs'][p].get('15m', {}),
                           summary['pairs'][p].get('trades_15m', {}))
        for p in PAIRS}
    summary['collector_finished_utc'] = utc(time.time())
    summary['duration_ms'] = round((time.time() - started) * 1000, 1)
    if erroneous:
        try:
            summary['diagnostics'] = {
                'dns': socket.gethostbyname(HOST),
                'python': sys.version.split()[0],
            }
        except Exception as e:  # noqa: BLE001
            summary['diagnostics'] = {'dns_error': str(e)}

    summary['trade_dedup'] = {
        'enabled': True,
        'applies_to': 'trades (rolling latest 100 only)',
        'not_applied_to': list(TRADE_WINDOWS),
        'state_file': TRADE_STATE.as_posix(),
        'max_ids_per_pair': TRADE_STATE_MAX_IDS,
    }
    (OUT / 'latest.json').write_text(
        json.dumps(summary, ensure_ascii=False, separators=(',', ':'), allow_nan=False),
        encoding='utf-8')

    overall = overall_status([s for _, _, s in all_slots])

    coverage = {}
    transport = {'http_requests': http_requests[0], 'datasets': len(all_slots),
                 'http_failures': [], 'datasets_without_http_200': []}
    freshness = {'evaluated_at_utc': summary['collector_finished_utc'],
                 'rule': 'age = now - source_epoch_s; unknown when the source exposes no timestamp',
                 'thresholds_s': STALE_THRESHOLDS_S, 'per_dataset': {}}
    quality = {'per_dataset': {}, 'flags': []}
    availability = {'per_dataset': {}, 'datasets_available': 0,
                    'datasets_expected': len(all_slots)}
    blocking = []

    for p in PAIRS:
        detail = {}
        for k in ORDER:
            slot = summary['pairs'][p].get(k, {})
            st = slot.get('status', 'missing')
            if k == 'book':
                req = BOOK_LIMIT
                got = min(slot.get('levels', {}).get('bids', 0),
                          slot.get('levels', {}).get('asks', 0))
            elif k in WINDOW_KEYS:
                req = None
                got = slot.get('count', 0)
            elif k == 'trades':
                req = SPECS['trades'][1]['limit']
                got = slot.get('count', 0)
            elif k in CANDLE_SPECS:
                req = CANDLE_SPECS[k]['required_min']
                got = slot.get('count', 0)
            else:
                req = None
                got = 1 if st == 'ok' else 0
            detail[k] = {
                'requested': req,
                'got': got,
                'pct': round(min(1.0, got / req) * 100, 2) if req else None,
                'covered': st in ('ok', 'incomplete', 'no_new_trades',
                                  'zero_trades_in_window', 'truncated'),
                'status': st,
            }
            if k in WINDOW_KEYS:
                pag = slot.get('pagination') or {}
                detail[k].update({
                    'metric': 'trades_count',
                    'metric_note': ('pct 对成交窗口为 null：笔数与窗口秒数量纲不同，'
                                    '笔数/秒数不是覆盖率'),
                    'window_seconds': slot.get('window', {}).get('seconds'),
                    'page_count': pag.get('pages_fetched'),
                    'page_limit': pag.get('page_limit'),
                    'last_page_full': pag.get('last_page_full'),
                    'pages_complete': pag.get('complete'),
                    'window_kind': slot.get('window_kind', 'rolling'),
                    'cross_check': (slot.get('cross_check') or {}).get('agreement'),
                })
            name = '%s/%s' % (p, k)
            age = slot.get('age_at_read_s')
            thr = slot.get('stale_threshold_s')
            verdict = freshness_verdict(age, thr)
            freshness['per_dataset'][name] = {
                'source_time': slot.get('source_time'),
                'age_s': age, 'threshold_s': thr, 'verdict': verdict,
                'known': thr is not None and age is not None}
            if verdict == 'stale':
                blocking.append('%s stale: age %ss > %ss' % (name, age, thr))
            elif verdict == 'unknown':
                blocking.append('%s freshness unknown (no usable source timestamp)' % name)
            quality['per_dataset'][name] = {
                'status': st,
                'quality_flags': slot.get('quality_flags', []),
                'data_quality': ('pass' if not slot.get('quality_flags') and
                                 st in ('ok', 'zero_trades_in_window') else
                                 'fail' if st in ('error', 'invalid') else 'warn')}
            for f in slot.get('quality_flags', []):
                quality['flags'].append({'dataset': name, 'flag': f})
            if st in ('ok', 'no_new_trades', 'zero_trades_in_window'):
                availability['datasets_available'] += 1
            availability['per_dataset'][name] = st
            if slot.get('http_status') != 200:
                transport['datasets_without_http_200'].append(
                    {'dataset': name, 'http_status': slot.get('http_status')})
            if st in ('incomplete', 'truncated'):
                blocking.append('%s incomplete: %s' % (name, ','.join(
                    slot.get('quality_flags', [])) or 'short series'))
            if st in ('error', 'invalid', 'missing'):
                blocking.append('%s failed: %s' % (name, slot.get('error', 'missing')))
        covered = [k for k in ORDER if detail[k]['covered']]
        coverage[p] = {
            'expected_datasets': len(ORDER),
            'covered_datasets': len(covered),
            'coverage_pct': round(len(covered) / len(ORDER) * 100, 2),
            'missing_datasets': [k for k in ORDER if k not in covered],
            'detail': detail,
        }

    transport['http_failures'] = [f for f in summary['failures'] if 'http_status' in f]
    availability['availability_pct'] = round(
        availability['datasets_available'] / availability['datasets_expected'] * 100, 2)

    health = {
        'schema': 3,
        'run_id': run_id,
        'generated_utc': summary['collector_finished_utc'],
        'overall': overall,
        'overall_ok': overall == 'ok',
        'blocking_issues': blocking,
        'transport': transport,
        'availability': availability,
        'freshness': freshness,
        'quality': quality,
        'requested_endpoints': len(all_slots),
        'ok_endpoints': ok,
        'incomplete_endpoints': incomplete,
        'error_endpoints': erroneous,
        'stale_freshness_endpoints': stale_n,
        'unknown_freshness_endpoints': unknown_n,
        'per_dataset': {
            '%s/%s' % (p, k): {
                'status': summary['pairs'][p].get(k, {}).get('status', 'missing'),
                'freshness': summary['pairs'][p].get(k, {}).get('freshness'),
                'freshness_at_read': freshness['per_dataset']['%s/%s' % (p, k)]['verdict'],
                'count': summary['pairs'][p].get(k, {}).get('count'),
                'required_min': (CANDLE_SPECS[k]['required_min']
                                 if k in CANDLE_SPECS else None),
                'unclosed_excluded': summary['pairs'][p].get(k, {}).get('excluded_unclosed'),
                'quality_flags': summary['pairs'][p].get(k, {}).get('quality_flags', []),
            }
            for p in PAIRS for k in ORDER
        },
        'coverage': coverage,
        'coverage_field_note': ('coverage.detail.pct 仅对 book / candles 有意义；成交窗口的 '
                                'trades 笔数与窗口秒数量纲不同，pct 一律为 null，改用 '
                                'trades_count / window_seconds / pagination 判断完整性'),
        'liquidity': summary['liquidity'],
        'liquidity_note': ('15m 零成交柱是流动性事实：占比≥50% 或当前窗口零成交记为 '
                           'liquidity_risk，accumulation_signal 恒为 false，不得解读为缩量吸筹'),
        'stale_data_note': ('新鲜度按读取时刻重算；stale/unknown 的数据不得用于实时判断。'
                            '15 分钟采集周期本身不能保证 10 分钟盘口新鲜度'),
        'staleness': freshness,
        'closed_candles_only': True,
        'failures': summary['failures'],
        'latest_json': 'data/latest.json',
        'eligibility_note': ('raw available volume is reported as data; trading eligibility '
                             'is never granted by this collector and stays false'),
        'eligible_for_trading': False,
    }
    (OUT / 'health.json').write_text(
        json.dumps(health, ensure_ascii=False, indent=1, allow_nan=False), encoding='utf-8')

    TRADE_STATE.write_text(
        json.dumps({'schema': 1,
                    'updated_utc': summary['collector_finished_utc'],
                    'max_ids_per_pair': TRADE_STATE_MAX_IDS,
                    'pairs': trade_state},
                   ensure_ascii=False, separators=(',', ':')),
        encoding='utf-8')

    run_meta = {
        'schema': 1,
        'run_id': run_id,
        'trigger': summary['trigger'],
        'collector_started_utc': summary['collector_started_utc'],
        'collector_finished_utc': summary['collector_finished_utc'],
        'duration_ms': summary['duration_ms'],
        'overall': overall,
        'datasets_ok': ok,
        'datasets_incomplete': incomplete,
        'datasets_error': erroneous,
        'http_requests': http_requests[0],
        'schedule_evidence': (
            'event=schedule: counts as one real scheduled cycle'
            if summary['trigger']['counts_as_schedule_evidence']
            else 'event=%s: manual/local run, must not be counted as a scheduled cycle'
                 % summary['trigger']['event']),
    }
    (OUT / 'run_meta.json').write_text(
        json.dumps(run_meta, ensure_ascii=False, indent=1), encoding='utf-8')

    manifest = write_manifest(run_id, summary['collector_started_utc'])

    print('run_id=%s' % run_id)
    print('datasets ok=%d incomplete=%d error=%d stale=%d unknown_freshness=%d / %d '
          '(http requests=%d)'
          % (ok, incomplete, erroneous, stale_n, unknown_n, len(all_slots),
             http_requests[0]))
    print('overall=%s manifest_files=%d blocking=%d'
          % (overall, len(manifest['files']), len(blocking)))
    for pair in PAIRS:
        print(' %s: %s' % (pair, ', '.join(
            '%s=%s/%s' % (k,
                          summary['pairs'][pair].get(k, {}).get('status'),
                          summary['pairs'][pair].get(k, {}).get('freshness_at_read', '-'))
            for k in ORDER)))
    if erroneous == 0:
        return 0
    return 1 if (ok or incomplete) else 2


def freshness_report(path):
    """Recompute true freshness at read time from the stored source epochs."""
    doc = json.loads(pathlib.Path(path).read_text(encoding='utf-8'))
    now = time.time()
    rows = []
    for pair, datasets in doc.get('pairs', {}).items():
        for key, slot in datasets.items():
            age = dataset_age(slot, now)
            thr = slot.get('stale_threshold_s')
            rows.append({'dataset': '%s/%s' % (pair, key),
                         'status': slot.get('status'),
                         'source_time': slot.get('source_time'),
                         'age_s': round(age, 3) if age is not None else None,
                         'threshold_s': thr,
                         'verdict': freshness_verdict(age, thr),
                         'quality_flags': slot.get('quality_flags', [])})
    out = {'read_at_utc': utc(now), 'snapshot_run_id': doc.get('run_id'),
           'collector_finished_utc': doc.get('collector_finished_utc'),
           'rule': 'age = now - source_epoch_s; unknown if no source timestamp',
           'datasets': rows}
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0


if __name__ == '__main__':
    if len(sys.argv) >= 3 and sys.argv[1] == '--freshness':
        sys.exit(freshness_report(sys.argv[2]))
    sys.exit(collect())
