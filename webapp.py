# -*- coding: utf-8 -*-
"""本地 Web 前端：纯标准库 HTTP 服务 + JSON API + 静态页面（static/index.html）。

用法:
  python3 webapp.py          # 启动后访问 http://127.0.0.1:8787/

设计:
- 纯标准库实现（Python 3.6 没有 http.server.ThreadingHTTPServer，
  用 socketserver.ThreadingMixIn + HTTPServer 手动组合，无第三方框架）；
- 统计全部复用 report.py 现有函数（build_stats_multi / rank_rows / n_qualified /
  get_returns / get_blocked）与 trend.py 的胜负口径（is_win / SEAT_WINDOW），
  保证与 CLI 数字一致；seat 逐笔口径同 trend.load_seat_records；
  一字（T+1开盘≈涨停，买不到）仅剔 buy 侧统计，sell 侧不受影响；
- lhb.db 经 common.connect() 只读使用（复用其 timeout=30）；
- get_returns 的 r_map（最贵一步，现读物化表 returns）为模块级单例，所有
  endpoint 共享同一份，并发首访只算一次（threading.Lock 双检）；get_blocked
  的一字集合同样单例；各 API 结果带
  300 秒内存 TTL 缓存；库更新后重启进程即可（或等 TTL 过期）。

API:
  GET /api/matrix?side=buy&min_count=20&top=100&anchor=YYYY-MM-DD(可选)
      多窗口胜率矩阵：行按累计(all)窗口胜率降序（同 report.py rank_rows），
      列 w30/w90/w180/w365/all 各含 {win_rate, valid, wins, avg_r}，
      另带双边累计金额、窗口下界日期、各窗口 pending/blocked（一字，仅 buy）总数。
  GET /api/seat?dept_code=XXX&side=buy&anchor=YYYY-MM-DD(可选)
      单席位详情：summary（累计/近20笔滚动，含 blocked 一字数）+ trades 逐笔
      （含 blocked 字段，一字行 win=null）+ series 双曲线数据。
  GET /api/overview?days=30
      概览卡片：窗口内上榜股票数、席位记录数、买/卖榜整体胜率与平均跟风收益、
      pending、buy_blocked（近30天买入侧一字数）。
"""
import json
import os
import re
import socketserver
import sqlite3
import sys
import threading
import time
from collections import deque
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

import report
import trend
from common import connect, fmt_date, parse_date

HOST = '127.0.0.1'
PORT = 8787
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, 'static')
DB_FILE = os.path.join(BASE_DIR, 'lhb.db')

# 矩阵窗口：(自然日N, key, 列名)，与 daily.py 的 WINDOWS 口径一致
WINDOWS = [(30, 'w30', '近30天'), (90, 'w90', '近90天'),
           (180, 'w180', '近半年'), (365, 'w365', '近1年')]
CACHE_TTL = 300.0
DATE_RE = re.compile(r'^\d{4}-\d{2}-\d{2}$')

CONTENT_TYPES = {
    '.html': 'text/html; charset=utf-8',
    '.js': 'application/javascript; charset=utf-8',
    '.css': 'text/css; charset=utf-8',
    '.json': 'application/json; charset=utf-8',
    '.svg': 'image/svg+xml',
    '.png': 'image/png',
    '.ico': 'image/x-icon',
}

# Host 头白名单：服务只绑回环地址，仅接受本机 Host（含省略端口），
# 防 DNS 重绑定/其他页面借浏览器发跨端口请求
_ALLOWED_HOSTS = frozenset({
    '%s:%d' % (HOST, PORT), 'localhost:%d' % PORT, HOST, 'localhost'})


class ApiError(Exception):
    """可预期错误（参数/数据问题），以 JSON 形式返回给前端。"""

    def __init__(self, message, status=400):
        Exception.__init__(self, message)
        self.status = status


# ---------- 简单内存 TTL 缓存 ----------

_cache = {}
_cache_lock = threading.Lock()

# r_map / blocked 集合单例（跨 endpoint 共享）：{'map': ..., 'expires': ...}
_returns_state = {'map': None, 'expires': 0.0}
_returns_lock = threading.Lock()
_blocked_state = {'set': None, 'expires': 0.0}
_blocked_lock = threading.Lock()


def cache_get(key):
    with _cache_lock:
        item = _cache.get(key)
        if item is None:
            return None
        expires, value = item
        if expires < time.time():
            _cache.pop(key, None)
            return None
        return value


def cache_set(key, value):
    with _cache_lock:
        if len(_cache) > 128:   # 防膨胀：超量直接清空（本地工具，可接受）
            _cache.clear()
        _cache[key] = (time.time() + CACHE_TTL, value)


def cached(key, fn):
    value = cache_get(key)
    if value is None:
        value = fn()
        cache_set(key, value)
    return value


def _returns_cached(conn):
    """get_returns 结果模块级单例：所有 endpoint 共享同一份 r_map。

    threading.Lock 双检：/api/overview 与 /api/matrix 并发首访只算一次；
    TTL 与各 API 缓存同步（CACHE_TTL）。allow_rebuild=False：连接为只读，
    物化表为空/缺表时直接空映射，不触发 rebuild/DROP。"""
    now = time.time()
    if _returns_state['map'] is not None and _returns_state['expires'] > now:
        return _returns_state['map']
    with _returns_lock:
        if (_returns_state['map'] is None
                or _returns_state['expires'] <= time.time()):
            _returns_state['map'] = report.get_returns(conn,
                                                       allow_rebuild=False)
            _returns_state['expires'] = time.time() + CACHE_TTL
        return _returns_state['map']


def _blocked_cached(conn):
    """get_blocked 结果（一字集合）模块级单例，机制同 _returns_cached。"""
    now = time.time()
    if _blocked_state['set'] is not None and _blocked_state['expires'] > now:
        return _blocked_state['set']
    with _blocked_lock:
        if (_blocked_state['set'] is None
                or _blocked_state['expires'] <= time.time()):
            _blocked_state['set'] = report.get_blocked(conn)
            _blocked_state['expires'] = time.time() + CACHE_TTL
        return _blocked_state['set']


# ---------- 通用小工具 ----------

def _open_conn():
    conn = connect(readonly=True)   # web 只读用库：绝不写库也不建表
    conn.row_factory = sqlite3.Row
    return conn


def _latest_date(conn):
    v = conn.execute('SELECT MAX(trade_date) FROM seats').fetchone()[0]
    if v is None:
        raise ApiError('库中无席位数据，请先运行 fetch.py / backfill.py', 503)
    return v


def _param_side(params):
    side = params.get('side', 'buy')
    if side not in ('buy', 'sell'):
        raise ApiError('side 只能是 buy 或 sell')
    return side


def _param_int(params, name, default, lo, hi):
    raw = params.get(name)
    if raw is None or raw == '':
        return default
    try:
        v = int(raw)
    except ValueError:
        raise ApiError('%s 需为整数: %r' % (name, raw))
    return max(lo, min(hi, v))


def _checked_date(raw):
    """校验 'YYYY-MM-DD'，返回原串；非法时抛 ApiError。"""
    if not DATE_RE.match(raw):
        raise ApiError('日期格式应为 YYYY-MM-DD: %r' % raw)
    try:
        parse_date(raw)
    except ValueError:
        raise ApiError('不是合法日期: %r' % raw)
    return raw


# ---------- /api/matrix ----------

def _cell(a):
    """席位某窗口统计 → JSON 单元格；agg 无该席位记录时为 None。"""
    if a is None:
        return None
    v = a['valid']
    return {'win_rate': round(a['wins'] * 100.0 / v, 4) if v else None,
            'valid': v, 'wins': a['wins'], 'count': a['count'],
            'avg_r': round(a['r_sum'] * 100.0 / v, 4) if v else None}


def _matrix(side, min_count, top, anchor_raw):
    conn = _open_conn()
    try:
        anchor = _checked_date(anchor_raw) if anchor_raw else _latest_date(conn)
        anchor_d = parse_date(anchor)
        cutoffs = [fmt_date(anchor_d - timedelta(days=n)) for n, _k, _l in WINDOWS]
        first_all = conn.execute(
            'SELECT MIN(trade_date) FROM seats WHERE trade_date <= ?',
            (anchor,)).fetchone()[0] or anchor
        r_map = _returns_cached(conn)
        b_map = _blocked_cached(conn) if side == 'buy' else None
        stats = report.build_stats_multi(conn, side, cutoffs + [None],
                                         end=anchor, r_map=r_map,
                                         blocked=b_map)
        agg_all = stats[None][0]
        rows_src = report.rank_rows(agg_all, min_count, top)
        # 双边累计金额（矩阵表「累计金额」列显示当前 side 的 amt，与 CLI 一致）
        buy_sum, sell_sum = {}, {}
        for dc, b, s in conn.execute(
                'SELECT dept_code, SUM(buy_amt), SUM(sell_amt) FROM seats '
                'WHERE trade_date <= ? GROUP BY dept_code', (anchor,)):
            buy_sum[dc] = b or 0.0
            sell_sum[dc] = s or 0.0
    finally:
        conn.close()

    keys = [k for _n, k, _l in WINDOWS] + ['all']
    rows = []
    for a in rows_src:
        dc = a['code']
        row = {'dept_code': dc, 'dept_name': a['name'],
               'amt': round(a['amt'], 2),
               'buy_amt': round(buy_sum.get(dc, 0.0), 2),
               'sell_amt': round(sell_sum.get(dc, 0.0), 2)}
        for key, c in zip(keys, cutoffs + [None]):
            row[key] = _cell(stats[c][0].get(dc))
        rows.append(row)

    windows, pendings, blockeds, totals = {}, {}, {}, {}
    for (n, key, label), c in zip(WINDOWS + [(None, 'all', '累计')],
                                  cutoffs + [None]):
        windows[key] = {'label': label, 'days': n, 'cutoff': c}
        pendings[key] = stats[c][2]
        blockeds[key] = stats[c][3]   # 一字（T+1开盘≈涨停）数，仅 buy 侧非零
        totals[key] = stats[c][1]

    return {'side': side, 'anchor': anchor, 'min_count': min_count, 'top': top,
            'first_date': first_all,
            'qualified': report.n_qualified(agg_all, min_count),
            'windows': windows, 'pending': pendings, 'blocked': blockeds,
            'totals': totals, 'rows': rows}


def api_matrix(params):
    side = _param_side(params)
    min_count = _param_int(params, 'min_count', 20, 1, 100000)
    top = _param_int(params, 'top', 100, 1, 500)
    anchor_raw = params.get('anchor') or ''
    return cached(('matrix', side, min_count, top, anchor_raw),
                  lambda: _matrix(side, min_count, top, anchor_raw))


# ---------- /api/seat ----------

def _seat_trades(conn, dept_code, side, r_map, end, blocked=None):
    """该席位在 side 榜上的逐笔记录（(日期,代码) 升序）。

    口径同 trend.load_seat_records：只取该 side 金额>0 的行；区别是同时保留
    buy/sell 双边金额供前端展示。blocked（一字集合）仅 buy 侧传入。"""
    if blocked is None:
        blocked = set()
    q = ('SELECT trade_date, code, name, buy_amt, sell_amt FROM seats '
         'WHERE dept_code = ?')
    args = [dept_code]
    if end:
        q += ' AND trade_date <= ?'
        args.append(end)
    recs = []
    for row in conn.execute(q, args):
        amt = row['buy_amt'] if side == 'buy' else row['sell_amt']
        if not amt or amt <= 0:
            continue
        recs.append({'trade_date': row['trade_date'], 'code': row['code'],
                     'name': row['name'] or '',
                     'buy_amt': row['buy_amt'], 'sell_amt': row['sell_amt'],
                     'r': r_map.get((row['trade_date'], row['code'])),
                     'blocked': (row['trade_date'], row['code']) in blocked})
    recs.sort(key=lambda t: (t['trade_date'], t['code']))
    return recs


def _stock_name_map(conn):
    """(trade_date, code) -> 股票名。seats.name 历史数据为空，从 stocks 补齐。"""
    names = {}
    for row in conn.execute(
            'SELECT trade_date, code, MAX(name) AS name FROM stocks '
            'GROUP BY trade_date, code'):
        names[(row['trade_date'], row['code'])] = row['name'] or ''
    return names


def _seat(dept_code, side, anchor_raw):
    conn = _open_conn()
    try:
        _latest_date(conn)
        end = _checked_date(anchor_raw) if anchor_raw else None
        r_map = _returns_cached(conn)
        b_set = _blocked_cached(conn) if side == 'buy' else set()
        row = conn.execute(
            'SELECT dept_name FROM seats WHERE dept_code = ? LIMIT 1',
            (dept_code,)).fetchone()
        if row is None:
            raise ApiError('未找到 dept_code=%s 的席位' % dept_code, 404)
        dept_name = row['dept_name'] or dept_code
        recs = _seat_trades(conn, dept_code, side, r_map, end, b_set)
        stock_names = _stock_name_map(conn)
    finally:
        conn.close()

    for t in recs:
        if not t['name']:
            t['name'] = stock_names.get((t['trade_date'], t['code']), '')

    # 累计 + 近 SEAT_WINDOW 笔滚动（仅有效记录入窗），口径同 trend.seat_mode：
    # pending/一字（blocked，仅 buy 侧）行沿用此前累计/滚动值，不进分母；
    # series 与 trades 等长，滚动未满窗为 null
    window = trend.SEAT_WINDOW
    hist = deque(maxlen=window)
    trades, cum, roll = [], [], []
    valid = wins = blocked_n = 0
    r_sum = 0.0
    amt_sum = 0.0
    for t in recs:
        r = t['r']
        w = None
        if t['blocked']:
            blocked_n += 1
        elif r is not None:
            valid += 1
            w = 1 if trend.is_win(side, r) else 0
            wins += w
            r_sum += r
            hist.append(w)
        amt_sum += (t['buy_amt'] if side == 'buy' else t['sell_amt']) or 0.0
        trades.append({'trade_date': t['trade_date'], 'code': t['code'],
                       'name': t['name'], 'buy_amt': t['buy_amt'],
                       'sell_amt': t['sell_amt'],
                       'r': None if r is None else round(r * 100.0, 4),
                       'win': w, 'blocked': 1 if t['blocked'] else 0})
        cum.append(round(wins * 100.0 / valid, 4) if valid else None)
        roll.append(round(sum(hist) * 100.0 / len(hist), 4)
                    if len(hist) == window else None)

    n_roll = len(hist)
    summary = {'count': len(recs), 'valid': valid,
               'pending': len(recs) - valid - blocked_n,
               'blocked': blocked_n,
               'wins': wins,
               'win_rate': round(wins * 100.0 / valid, 4) if valid else None,
               'avg_r': round(r_sum * 100.0 / valid, 4) if valid else None,
               'amt': round(amt_sum, 2),
               'roll20': {'n': n_roll, 'wins': sum(hist),
                          'win_rate': (round(sum(hist) * 100.0 / n_roll, 4)
                                       if n_roll == window else None)}}
    return {'dept_code': dept_code, 'dept_name': dept_name, 'side': side,
            'anchor': end,
            'range': {'first': recs[0]['trade_date'] if recs else None,
                      'last': recs[-1]['trade_date'] if recs else None},
            'summary': summary, 'trades': trades,
            'series': {'cum_win_rate': cum, 'roll20_win_rate': roll}}


def api_seat(params):
    dept_code = params.get('dept_code')
    if not dept_code:
        raise ApiError('缺少 dept_code 参数')
    side = _param_side(params)
    anchor_raw = params.get('anchor') or ''
    return cached(('seat', dept_code, side, anchor_raw),
                  lambda: _seat(dept_code, side, anchor_raw))


# ---------- /api/overview ----------

def _side_totals(agg):
    """把按席位 agg 汇总成整体口径（整体胜率/平均跟风收益/累计金额）。"""
    rec = {'records': 0, 'valid': 0, 'wins': 0, 'r_sum': 0.0, 'amt': 0.0}
    for a in agg.values():
        rec['records'] += a['count']
        rec['valid'] += a['valid']
        rec['wins'] += a['wins']
        rec['r_sum'] += a['r_sum']
        rec['amt'] += a['amt']
    return rec


def _overview(days):
    conn = _open_conn()
    try:
        latest = _latest_date(conn)
        cutoff = fmt_date(parse_date(latest) - timedelta(days=days))
        r_map = _returns_cached(conn)
        b_map = _blocked_cached(conn)
        res = {}
        for side in ('buy', 'sell'):
            agg, _total, pending, blocked_n = report.build_stats_multi(
                conn, side, [cutoff], end=latest, r_map=r_map,
                blocked=b_map if side == 'buy' else None)[cutoff]
            t = _side_totals(agg)
            res[side] = {'records': t['records'], 'valid': t['valid'],
                         'wins': t['wins'], 'pending': pending,
                         'blocked': blocked_n,
                         'win_rate': (round(t['wins'] * 100.0 / t['valid'], 4)
                                      if t['valid'] else None),
                         'avg_r': (round(t['r_sum'] * 100.0 / t['valid'], 4)
                                   if t['valid'] else None),
                         'amt': round(t['amt'], 2)}
        stock_count = conn.execute(
            'SELECT COUNT(DISTINCT code) FROM stocks '
            'WHERE trade_date >= ? AND trade_date <= ?',
            (cutoff, latest)).fetchone()[0]
        seat_records = conn.execute(
            'SELECT COUNT(*) FROM seats '
            'WHERE trade_date >= ? AND trade_date <= ?',
            (cutoff, latest)).fetchone()[0]
        # pending（整体市场温度）：窗口内上榜 股·日 中跟风收益仍为 None 的次数
        stock_days = 0
        pending_days = 0
        for td, code in conn.execute(
                'SELECT DISTINCT trade_date, code FROM stocks '
                'WHERE trade_date >= ? AND trade_date <= ?', (cutoff, latest)):
            stock_days += 1
            if r_map.get((td, code)) is None:
                pending_days += 1
    finally:
        conn.close()
    return {'days': days, 'window_start': cutoff, 'window_end': latest,
            'stock_count': stock_count, 'stock_days': stock_days,
            'seat_records': seat_records,
            'buy': res['buy'], 'sell': res['sell'], 'pending': pending_days,
            'buy_blocked': res['buy']['blocked']}


def api_overview(params):
    days = _param_int(params, 'days', 30, 1, 3650)
    return cached(('overview', days), lambda: _overview(days))


# ---------- HTTP 服务 ----------

API_ROUTES = {'matrix': api_matrix, 'seat': api_seat, 'overview': api_overview}


class Handler(BaseHTTPRequestHandler):
    server_version = 'StockTigerWeb/1.0'
    protocol_version = 'HTTP/1.1'

    def do_GET(self):
        self._handle(False)

    def do_HEAD(self):
        self._handle(True)

    def _handle(self, head_only):
        try:
            # Host 头校验：仅允许本机回环地址（含省略端口），其余 403
            host = (self.headers.get('Host') or '').strip().lower()
            if host not in _ALLOWED_HOSTS:
                raise ApiError('Host 不允许: %r' % host, 403)
            parsed = urlparse(self.path)
            if parsed.path.startswith('/api/'):
                name = parsed.path[len('/api/'):].strip('/')
                fn = API_ROUTES.get(name)
                if fn is None:
                    raise ApiError('未知接口: %s' % parsed.path, 404)
                params = {k: v[0] for k, v in parse_qs(parsed.query).items()}
                data = fn(params)
                self._send(200, 'application/json; charset=utf-8',
                           json.dumps(data, ensure_ascii=False).encode('utf-8'),
                           head_only)
            else:
                self._static(parsed.path, head_only)
        except (BrokenPipeError, ConnectionResetError):
            # 客户端已断开（curl 提前中断等）：静默丢弃，不回包也不再抛
            self.close_connection = True
        except ApiError as e:
            self._send(e.status, 'application/json; charset=utf-8',
                       json.dumps({'error': str(e)},
                                  ensure_ascii=False).encode('utf-8'),
                       head_only)
        except Exception as e:
            self._send(500, 'application/json; charset=utf-8',
                       json.dumps({'error': '服务器内部错误: %r' % e},
                                  ensure_ascii=False).encode('utf-8'),
                       head_only)

    def _static(self, path, head_only):
        rel = path.lstrip('/') or 'index.html'
        if rel.endswith('/'):
            rel += 'index.html'
        full = os.path.normpath(os.path.join(STATIC_DIR, rel))
        if not full.startswith(STATIC_DIR + os.sep) or not os.path.isfile(full):
            raise ApiError('文件不存在: %s' % path, 404)
        ext = os.path.splitext(full)[1].lower()
        ctype = CONTENT_TYPES.get(ext, 'application/octet-stream')
        with open(full, 'rb') as f:
            body = f.read()
        self._send(200, ctype, body, head_only)

    def _send(self, code, ctype, body, head_only):
        # 对端断开时写 socket 抛 BrokenPipe/ConnectionReset：静默忽略，
        # 避免上层 except 再对已断开的 socket 发 500 造成二次异常
        try:
            self.send_response(code)
            self.send_header('Content-Type', ctype)
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            if not head_only:
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def log_message(self, fmt, *args):
        # 默认实现在 stderr 重定向到文件时（py3.6 块缓冲）看不到日志，这里补 flush
        sys.stderr.write('%s - - [%s] %s\n'
                         % (self.address_string(), self.log_date_time_string(),
                            fmt % args))
        sys.stderr.flush()


class ThreadedHTTPServer(socketserver.ThreadingMixIn, HTTPServer):
    """Python 3.6 无 http.server.ThreadingHTTPServer，手动组合 ThreadingMixIn。"""

    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        # 客户端中途断开属常态：keep-alive 等下一请求时对端 RST 会在
        # handle_one_request 的 rfile.readline 处抛 ConnectionReset（发生在
        # _handle/_send 之外），这里静默忽略不打 traceback；其余异常仍走默认打印
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError, ConnectionResetError)):
            return
        HTTPServer.handle_error(self, request, client_address)


def main():
    index = os.path.join(STATIC_DIR, 'index.html')
    if not os.path.isfile(index):
        print('警告: 未找到 %s' % index)
    srv = ThreadedHTTPServer((HOST, PORT), Handler)
    print('龙虎榜 Web 服务已启动（Ctrl+C 停止）', flush=True)
    print('  访问地址: http://%s:%d/' % (HOST, PORT), flush=True)
    print('  数据库: %s（只读） ｜ 统计口径与 report/trend CLI 一致，结果缓存 %.0fs'
          % (DB_FILE, CACHE_TTL))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print('\n已停止')
    finally:
        srv.server_close()


if __name__ == '__main__':
    main()
