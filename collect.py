"""Read-only Gate public market collector.

Only public spot market endpoints are touched. No API key, no secret, no
account, no wallet and no trading endpoint is used or required.
"""
import concurrent.futures
import datetime
import hashlib
import json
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
SCHEMA = 3
OUT = pathlib.Path('data')
RAW = pathlib.Path('raw')
TRADE_STATE = OUT / 'trade_state.json'
TRADE_STATE_MAX_IDS = 4000

# Staleness is judged at collection time against the real timestamps returned by Gate,
# never against a constant. Each threshold below is the maximum tolerated age of the
# newest returned observation for that dataset.
STALE_THRESHOLDS_S = {
    'book': 600,
    'trades': 600,
    '15m': 1800,
    '1h': 7200,
    '1d': 172800,
}

STEP = {'15m': 900, '1h': 3600, '1d': 86400}
SPECS = {
    'book': ('order_book', {'limit': 100}),
    'trades': ('trades', {'limit': 100}),
    '15m': ('candlesticks', {'interval': '15m', 'limit': 100}),
    '1h': ('candlesticks', {'interval': '1h', 'limit': 75}),
    '1d': ('candlesticks', {'interval': '1d', 'limit': 65}),
}
ORDER = ('book', 'trades', '15m', '1h', '1d')
EXPECTED_REQUESTS = len(PAIRS) * len(SPECS)
FAST_MOVE_LIMIT_S = 600
CLOCK_SKEW_TOLERANCE_S = 2


def utc(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).isoformat(
        timespec='milliseconds').replace('+00:00', 'Z')


def request(endpoint, **params):
    """Perform one public GET. Always returns a record, never raises."""
    url = BASE + endpoint + '?' + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={
        'User-Agent': 'gate-public-feed/1.1 (read-only public market data)',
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
        except Exception:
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
        if p <= 0 or n < 0:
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


def book_summary(r, pair):
    d = r.get('data')
    if not isinstance(d, dict):
        raise ValueError('order book payload is not an object')
    for key in ('current', 'update', 'bids', 'asks'):
        if key not in d:
            raise ValueError('order book payload missing %r' % key)
    ts = int(d['current']) / 1000.0
    updated = int(d['update']) / 1000.0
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
    if any(p <= 0 or n < 0 for p, n in bids + asks):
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
    truncated = min(len(bids), len(asks)) < SPECS['book'][1]['limit']
    return {
        'status': 'ok',
        'freshness': 'fresh' if not flags else 'stale',
        'quality_flags': flags,
        'pair_verified': pair,
        'source_time': utc(ts),
        'last_book_update': utc(updated),
        'source_age_s': round(age, 3),
        'update_lag_s': round(lag, 3),
        'fresh_at_capture': not flags,
        'requested_levels': SPECS['book'][1]['limit'],
        'levels': {'bids': len(bids), 'asks': len(asks)},
        'level_coverage': {
            'bids_pct': round(min(1.0, len(bids) / SPECS['book'][1]['limit']) * 100, 2),
            'asks_pct': round(min(1.0, len(asks) / SPECS['book'][1]['limit']) * 100, 2),
            'complete': len(bids) >= SPECS['book'][1]['limit']
                        and len(asks) >= SPECS['book'][1]['limit'],
            'missing_bids': max(0, SPECS['book'][1]['limit'] - len(bids)),
            'missing_asks': max(0, SPECS['book'][1]['limit'] - len(asks)),
        },
        'depth_truncated': truncated,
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
        'impact': {
            str(u): {'buy': impact(asks, mid, u, 'buy'),
                     'sell': impact(bids, mid, u, 'sell')}
            for u in (450, 1500)
        },
    }


def trade_summary(r, pair, seen_ids=None):
    d = r.get('data')
    if not isinstance(d, list):
        raise ValueError('trades payload is not a list')
    seen_ids = set(seen_ids or ())
    rows = []
    new_ids = []
    seen = set()
    unknown_side = 0
    malformed = 0
    duplicates = 0
    cross_duplicates = 0
    for x in d:
        if not isinstance(x, dict) or x.get('currency_pair') != pair:
            raise ValueError('trade identity mismatch')
        side = x.get('side')
        if side not in ('buy', 'sell'):
            unknown_side += 1
            continue
        tid = x.get('id')
        tid_s = str(tid)
        if tid in seen:
            duplicates += 1
            continue
        seen.add(tid)
        if tid_s in seen_ids:
            cross_duplicates += 1
            continue
        try:
            ms = x.get('create_time_ms')
            if ms in (None, ''):
                t = float(x['create_time'])
            else:
                t = float(ms) / 1000.0
            p = float(x['price'])
            q = float(x['amount'])
        except (KeyError, TypeError, ValueError):
            malformed += 1
            continue
        if p <= 0 or q <= 0 or t > r['fetched_at'] + 5:
            malformed += 1
            continue
        rows.append((t, side, p, q, p * q, tid_s))
        new_ids.append(tid_s)
    if not rows:
        if cross_duplicates:
            return {
                'status': 'no_new_trades',
                'freshness': 'unknown',
                'quality_flags': ['no_new_trades_since_last_run'],
                'pair_verified': pair,
                'requested_limit': SPECS['trades'][1]['limit'],
                'returned_rows': len(d),
                'count': 0,
                'new_count': 0,
                'dropped': {'malformed': malformed, 'unknown_side': unknown_side,
                            'duplicate_id': duplicates,
                            'cross_run_duplicate': cross_duplicates},
                '_new_ids': [],
                'note': 'every returned print was already counted in an earlier run',
            }
        raise ValueError('no usable trades (%d malformed, %d unknown side)'
                         % (malformed, unknown_side))
    rows.sort(key=lambda z: (z[0], z[4]))
    buy = sum(z[4] for z in rows if z[1] == 'buy')
    sell = sum(z[4] for z in rows if z[1] == 'sell')
    total = buy + sell
    age = r['fetched_at'] - rows[-1][0]
    flags = []
    if unknown_side:
        flags.append('unknown_side_dropped')
    if malformed:
        flags.append('malformed_trade_dropped')
    if cross_duplicates:
        flags.append('cross_run_duplicate_dropped')
    if age > STALE_THRESHOLDS_S['trades']:
        flags.append('stale_last_trade')
    if len(rows) < len(d) - duplicates - cross_duplicates - malformed - unknown_side:
        flags.append('rows_unexpectedly_dropped')
    return {
        'status': 'ok',
        'freshness': 'fresh' if not flags else 'stale',
        'quality_flags': flags,
        'pair_verified': pair,
        'requested_limit': SPECS['trades'][1]['limit'],
        'returned_rows': len(d),
        'count': len(rows),
        'new_count': len(rows),
        'dropped': {'malformed': malformed, 'unknown_side': unknown_side,
                    'duplicate_id': duplicates,
                    'cross_run_duplicate': cross_duplicates},
        'first_trade': utc(rows[0][0]),
        'last_trade': utc(rows[-1][0]),
        'last_trade_age_s': round(age, 3),
        'stale_threshold_s': STALE_THRESHOLDS_S['trades'],
        'window_seconds': round(rows[-1][0] - rows[0][0], 3),
        'buy_usdt': round(buy, 6),
        'sell_usdt': round(sell, 6),
        'net_usdt': round(buy - sell, 6),
        'total_usdt': round(total, 6),
        'buy_share_pct': round(buy / total * 100, 4) if total else None,
        'sell_share_pct': round(sell / total * 100, 4) if total else None,
        'vwap': round(sum(z[2] * z[3] for z in rows) / sum(z[3] for z in rows), 10),
        'max_trade_usdt': round(max(z[4] for z in rows), 6),
        '_new_ids': new_ids,
        'note': ('taker-side aggregate over %d newly seen prints (cross-run duplicates '
                 'excluded: %d); not a persistent-flow signal' % (len(rows), cross_duplicates)),
    }


def candle_summary(r, step, requested_limit):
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
    expected_closed = max(requested_limit - 1, 1)
    flags = []
    if gaps:
        flags.append('gap_in_series')
    if any(dropped[k] for k in ('malformed', 'misaligned', 'duplicate', 'ohlc_invalid')):
        flags.append('rows_rejected')
    if len(closed) < expected_closed:
        flags.append('shorter_than_requested')
    zero_volume = sum(1 for x in closed if x[5] == 0)
    last_close_age = cut - (closed[-1][0] + step)
    return {
        'status': 'ok' if not flags else 'incomplete',
        'freshness': 'fresh' if last_close_age <= 2 * step else 'stale',
        'quality_flags': flags,
        'last_close_age_s': round(last_close_age, 3),
        'stale_threshold_s': 2 * step,
        'closed_only': True,
        'excluded_unclosed': dropped['unclosed'],
        'interval_seconds': step,
        'requested_limit': requested_limit,
        'returned_rows': len(rows),
        'count': len(closed),
        'expected_closed': expected_closed,
        'dropped': dropped,
        'first_open_utc': utc(closed[0][0]),
        'last_open_utc': utc(closed[-1][0]),
        'last_close_utc': utc(closed[-1][0] + step),
        'continuity': {'ok': not gaps, 'gaps': gaps[:10], 'gap_count': len(gaps)},
        'zero_volume_count': zero_volume,
        'quote_volume_total': round(sum(x[5] for x in closed), 6),
        'base_volume_total': round(sum(x[6] for x in closed), 8),
        'columns': ['open_time', 'open', 'high', 'low', 'close',
                    'quote_volume', 'base_volume'],
        'bars': [x for x in closed] if step >= 3600 else closed[-32:],
        'bars_omitted': 0 if step >= 3600 else max(0, len(closed) - 32),
    }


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
        'request_plan': {k: {'endpoint': v[0], 'params': v[1]} for k, v in SPECS.items()},
        'requested_endpoints': EXPECTED_REQUESTS,
        'failures': [],
        'read_hint': ('freshness must be recomputed at read time as now - source_time; '
                      'do not reuse fresh_at_capture'),
    }

    try:
        trade_state = json.loads(TRADE_STATE.read_text(encoding='utf-8')).get('pairs', {})
    except (OSError, ValueError):
        trade_state = {}

    def fetch(pair, key):
        endpoint, params = SPECS[key]
        return request(endpoint, currency_pair=pair, **params)

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        jobs = {pool.submit(fetch, p, k): (p, k) for p in PAIRS for k in ORDER}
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
                elif key == 'trades':
                    val = trade_summary(
                        rec, pair, trade_state.get(pair, {}).get('ids', []))
                    new_ids = val.pop('_new_ids', [])
                    if new_ids:
                        merged = list(trade_state.get(pair, {}).get('ids', [])) + new_ids
                        trade_state[pair] = {'ids': merged[-TRADE_STATE_MAX_IDS:],
                                             'last_run_id': run_id}
                else:
                    val = candle_summary(rec, STEP[key], SPECS[key][1]['limit'])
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
                }
                summary['failures'].append({
                    'pair': pair, 'dataset': key, 'url': rec['url'],
                    'http_status': rec['http_status'],
                    'error': slot[key]['error'], 'stage': 'validation',
                })

    total = 0
    ok = 0
    incomplete = 0
    erroneous = 0
    stale = 0
    for pair in PAIRS:
        for key in ORDER:
            total += 1
            slot = summary['pairs'][pair].get(key, {})
            st = slot.get('status', 'error')
            if st in ('ok', 'no_new_trades'):
                ok += 1
            elif st == 'incomplete':
                incomplete += 1
            else:
                erroneous += 1
            if slot.get('freshness') == 'stale':
                stale += 1
    summary['totals'] = {'requested': total, 'ok': ok, 'incomplete': incomplete,
                         'error': erroneous, 'stale_freshness': stale}
    summary['all_endpoints_collected'] = erroneous == 0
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
        'state_file': TRADE_STATE.as_posix(),
        'max_ids_per_pair': TRADE_STATE_MAX_IDS,
    }
    (OUT / 'latest.json').write_text(
        json.dumps(summary, ensure_ascii=False, separators=(',', ':'), allow_nan=False),
        encoding='utf-8')

    if erroneous == total:
        overall = 'failed'
    elif erroneous:
        overall = 'partial'
    elif stale or incomplete:
        overall = 'degraded'
    else:
        overall = 'ok'
    coverage = {}
    staleness = {'evaluated_at_utc': summary['collector_finished_utc'],
                 'thresholds_s': STALE_THRESHOLDS_S, 'per_dataset': {}}
    for p in PAIRS:
        detail = {}
        for k in ORDER:
            slot = summary['pairs'][p].get(k, {})
            st = slot.get('status', 'missing')
            if k == 'book':
                req = SPECS['book'][1]['limit']
                got = min(slot.get('levels', {}).get('bids', 0),
                          slot.get('levels', {}).get('asks', 0))
            elif k == 'trades':
                req = SPECS['trades'][1]['limit']
                got = slot.get('count', 0)
            else:
                req = SPECS[k][1]['limit']
                got = slot.get('count', 0)
            detail[k] = {
                'requested': req,
                'got': got,
                'pct': round(min(1.0, got / req) * 100, 2) if req else None,
                'covered': st in ('ok', 'incomplete', 'no_new_trades'),
                'status': st,
            }
            if k == 'trades':
                age = slot.get('last_trade_age_s')
            elif k == 'book':
                age = slot.get('source_age_s')
            else:
                age = slot.get('last_close_age_s')
            thr = STALE_THRESHOLDS_S[k]
            if age is None:
                verdict = 'unknown'
            elif age > thr:
                verdict = 'stale'
            else:
                verdict = 'fresh'
            staleness['per_dataset']['%s/%s' % (p, k)] = {
                'age_s': age, 'threshold_s': thr, 'verdict': verdict}
        covered = [k for k in ORDER if detail[k]['covered']]
        coverage[p] = {
            'expected_datasets': len(ORDER),
            'covered_datasets': len(covered),
            'coverage_pct': round(len(covered) / len(ORDER) * 100, 2),
            'missing_datasets': [k for k in ORDER if k not in covered],
            'detail': detail,
        }

    health = {
        'schema': 2,
        'run_id': run_id,
        'generated_utc': summary['collector_finished_utc'],
        'overall': overall,
        'requested_endpoints': total,
        'ok_endpoints': ok,
        'incomplete_endpoints': incomplete,
        'error_endpoints': erroneous,
        'stale_freshness_endpoints': stale,
        'per_dataset': {
            '%s/%s' % (p, k): {
                'status': summary['pairs'][p].get(k, {}).get('status', 'missing'),
                'freshness': summary['pairs'][p].get(k, {}).get('freshness'),
                'count': summary['pairs'][p].get(k, {}).get('count'),
                'unclosed_excluded': summary['pairs'][p].get(k, {}).get('excluded_unclosed'),
            }
            for p in PAIRS for k in ORDER
        },
        'coverage': coverage,
        'staleness': staleness,
        'closed_candles_only': True,
        'failures': summary['failures'],
        'latest_json': 'data/latest.json',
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

    manifest = write_manifest(run_id, summary['collector_started_utc'])

    print('run_id=%s' % run_id)
    print('endpoints ok=%d incomplete=%d error=%d stale_freshness=%d / %d'
          % (ok, incomplete, erroneous, stale, total))
    print('overall=%s manifest_files=%d' % (overall, len(manifest['files'])))
    for pair in PAIRS:
        print(' %s: %s' % (pair, ', '.join(
            '%s=%s/%s' % (k,
                          summary['pairs'][pair].get(k, {}).get('status'),
                          summary['pairs'][pair].get(k, {}).get('freshness', '-'))
            for k in ORDER)))
    if erroneous == 0:
        return 0
    return 1 if (ok or incomplete) else 2


if __name__ == '__main__':
    sys.exit(collect())
