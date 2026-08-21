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
  一字（T+1开盘≈涨停，买不到）剔出统计不计胜率；
- lhb.db 经 common.connect() 只读使用（复用其 timeout=30）；
- get_returns 的 r_map（最贵一步，现读物化表 returns）为模块级单例，所有
  endpoint 共享同一份，并发首访只算一次（threading.Lock 双检）；get_blocked
  的一字集合同样单例；各 API 结果带
  300 秒内存 TTL 缓存；库更新后重启进程即可（或等 TTL 过期）。

API:
  GET /api/matrix?min_count=20&top=100&anchor=YYYY-MM-DD(可选)
      多窗口胜率矩阵（买入侧）：行按累计(all)窗口胜率降序（同 report.py rank_rows），
      列 w30/w90/w180/w365/all 各含 {win_rate, valid, wins, avg_r}，
      另带双边累计金额、窗口下界日期、各窗口 pending/blocked（一字）总数。
  GET /api/seat?dept_code=XXX&anchor=YYYY-MM-DD(可选)
      单席位详情（买入侧）：summary（累计/近20笔滚动，含 blocked 一字数）+ trades 逐笔
      （含 blocked 字段，一字行 win=null，双边金额保留展示）+ series 双曲线数据。
  GET /api/overview?days=30
      概览卡片：窗口内上榜股票数、席位记录数、买入榜整体胜率与平均跟风收益、
      pending、buy_blocked（近30天一字数）。
  GET /api/board?anchor=YYYY-MM-DD(可选)
      最新一期龙虎榜（stocks 表 MAX(trade_date)）：每只上榜股票（涨跌幅/上榜原因/
      收盘价/全榜买入合计与净买入，SUM 覆盖该股当日全部席位、不筛门槛）+ 其净买入
      席位（净买入>100万，按买入额降序，当日买入/卖出/净买入）+ 各席位全历史战绩
      （胜率%/有效样本/胜场/平均跟风%，截至 anchor：seats trade_date<=anchor
      且 r 仅计 realized_on<=anchor 的已实现记录，防未来数据）；
      股票按净买入席位口径的当日净买入合计降序。
  GET /api/pairs
      联动席位对：同 trade_date 同 code 共同净买入（>100万）的席位对（dept_code
      排序对 a<b）排行。排除 dept_name 含「机构专用/沪股通/深股通」的通道型席位
      （不参与配对，但其行仍计入 freq/N 随机基线，保持口径一致）；n=共同出现的
      (日期,股)数，lift = n / (freq_a*freq_b/N)（freq_x=该席位净买入上榜(日期,股)
      总数，N=全部净买入行数）；联手胜率/平均跟风% 只统计共同记录中剔一字
      （blocked）后 r 非 None 的样本；仅返回 n>=PAIR_MIN_N(8) 的对，按 lift 降序。
      扫库与配对抽为 _pairs_core(end)（缓存键随 end 区分），供 /api/signals
      以 end=anchor 复用（回看时防未来数据）。
  GET /api/signals?anchor=YYYY-MM-DD(可选)
      次日跟买信号：anchor 日（默认 stocks MAX(trade_date)，可回看历史榜单）
      每只上榜股票的综合跟买分（满分100=胜率40+状态30+期望20+联动10，样本
      席位=当日净买入>100万）：胜率/期望按席位全历史战绩（截至 anchor：
      trade_date<=anchor 且 r 仅计 realized_on<=anchor，防未来数据，
      有效样本>=5）按买入额加权；状态按席位近20笔
      （净买入记录倒序、跳一字与pending 后前20笔）胜率加权（状态样本>=5）；
      联动=min(强联动对同现数×5,10)，强联动对=/api/pairs 中 lift>=10 且 n>=8
      的对（回看时配对统计同样截至 anchor）。附带 T日涨幅/收盘价/净买入合计、
      limit_up（T日涨停→T+1大概率一字
      买不到：主板>=9.7/创业·科创>=19.7/北交所>=29/ST>=4.7）与 realized_r
      （anchor 日跟风已实现收益，回看历史时对照信号对错；realized_blocked
      为其一字标记，true 时该收益实际买不到），按综合分降序。
"""
import json
import os
import re
import socket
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

HOST = '0.0.0.0'   # 绑全部网卡，支持本机 IP / 局域网访问
PORT = 8787
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, 'static')
DB_FILE = os.path.join(BASE_DIR, 'lhb.db')

# 矩阵窗口：(自然日N, key, 列名)，与 daily.py 的 WINDOWS 口径一致
WINDOWS = [(30, 'w30', '近30天'), (90, 'w90', '近90天'),
           (180, 'w180', '近半年'), (365, 'w365', '近1年')]
CACHE_TTL = 300.0
DATE_RE = re.compile(r'^\d{4}-\d{2}-\d{2}$')

# /api/pairs：配对排除的通道型席位关键字（机构专用/沪深股通，用户不要这类）
PAIR_EXCLUDE_KEYWORDS = ('机构专用', '沪股通', '深股通')
PAIR_MIN_N = 8   # 共同次数下限，低于此为噪音不展示

CONTENT_TYPES = {
    '.html': 'text/html; charset=utf-8',
    '.js': 'application/javascript; charset=utf-8',
    '.css': 'text/css; charset=utf-8',
    '.json': 'application/json; charset=utf-8',
    '.svg': 'image/svg+xml',
    '.png': 'image/png',
    '.ico': 'image/x-icon',
}

# Host 头白名单：防 DNS 重绑定（公网域名解析到本机借浏览器同源读 API）。
# 允许：localhost/127.0.0.1 或任何 RFC1918 私网 IPv4（本服务只在内网/本机
# 场景使用，绑 0.0.0.0 后本机 IP、局域网 IP 都应放行）；端口任意（含省略）。
import ipaddress as _ipaddress

def _host_allowed(host):
    """host 形如 '10.0.0.5:8787' 或 'localhost'（已 lower）。"""
    name = host.rsplit(':', 1)[0] if host.count(':') == 1 else host  # 去端口（裸 IPv6 不适用本场景）
    if name in ('localhost', '127.0.0.1', '::1'):
        return True
    try:
        return _ipaddress.ip_address(name).is_private
    except ValueError:
        return False   # 公网域名/其他名字一律拒绝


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
    """get_returns_with_realized 结果模块级单例：{(trade_date, code): (r, realized_on)}。

    threading.Lock 双检：/api/overview 与 /api/matrix 并发首访只算一次；
    TTL 与各 API 缓存同步（CACHE_TTL）。allow_rebuild=False：连接为只读，
    物化表为空/缺表时直接空映射，不触发 rebuild/DROP。
    取值路径用视图函数（不重复缓存）：_r_view 投影出纯 r 映射（全库现值
    口径，matrix/overview/seat/pairs 等实时面板用）；_r_map_asof 取截至
    某 anchor 的 point-in-time 映射（回看路径防未来数据用）。"""
    now = time.time()
    if _returns_state['map'] is not None and _returns_state['expires'] > now:
        return _returns_state['map']
    with _returns_lock:
        if (_returns_state['map'] is None
                or _returns_state['expires'] <= time.time()):
            _returns_state['map'] = report.get_returns_with_realized(
                conn, allow_rebuild=False)
            _returns_state['expires'] = time.time() + CACHE_TTL
        return _returns_state['map']


def _r_view(rm):
    """{(td,code): (r, realized_on)} -> {key: r} 投影（全库现值口径）。"""
    return {k: v[0] for k, v in rm.items()}


def _r_map_asof(rm, anchor):
    """截至 anchor 日的 point-in-time r 映射：realized_on > anchor（含 NULL）
    的 r 置 None（pending）——r 约 T+2 才实现，回看统计（_board/_signals）
    只能用当时已落地的收益，防未来数据。anchor=None 不截断（等价 _r_view）。"""
    if anchor is None:
        return _r_view(rm)
    return {k: (v[0] if v[1] is not None and v[1] <= anchor else None)
            for k, v in rm.items()}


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


def _matrix(min_count, top, anchor_raw):
    conn = _open_conn()
    try:
        anchor = _checked_date(anchor_raw) if anchor_raw else _latest_date(conn)
        anchor_d = parse_date(anchor)
        cutoffs = [fmt_date(anchor_d - timedelta(days=n)) for n, _k, _l in WINDOWS]
        first_all = conn.execute(
            'SELECT MIN(trade_date) FROM seats WHERE trade_date <= ?',
            (anchor,)).fetchone()[0] or anchor
        # 实时面板（matrix/overview/seat）口径不变：全库现值 r，不做
        # realized_on 截断（anchor 仅截 seats 日期窗口，与修复前一致）
        r_map = _r_view(_returns_cached(conn))
        b_map = _blocked_cached(conn)
        stats = report.build_stats_multi(conn, cutoffs + [None],
                                         end=anchor, r_map=r_map,
                                         blocked=b_map)
        agg_all = stats[None][0]
        rows_src = report.rank_rows(agg_all, min_count, top)
        # 双边累计金额（矩阵表「累计金额」列显示买入侧 amt，与 CLI 一致；
        # buy/sell 双向均保留展示，属信息展示非统计）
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
        blockeds[key] = stats[c][3]   # 一字（T+1开盘≈涨停）数
        totals[key] = stats[c][1]

    return {'anchor': anchor, 'min_count': min_count, 'top': top,
            'first_date': first_all,
            'qualified': report.n_qualified(agg_all, min_count),
            'windows': windows, 'pending': pendings, 'blocked': blockeds,
            'totals': totals, 'rows': rows}


def api_matrix(params):
    min_count = _param_int(params, 'min_count', 20, 1, 100000)
    top = _param_int(params, 'top', 100, 1, 500)
    anchor_raw = params.get('anchor') or ''
    return cached(('matrix', min_count, top, anchor_raw),
                  lambda: _matrix(min_count, top, anchor_raw))


# ---------- /api/seat ----------

def _seat_trades(conn, dept_code, r_map, end, blocked=None):
    """该席位在买入侧（净买入 buy_amt-sell_amt > 100万）的逐笔记录（(日期,代码) 升序）。

    口径同 trend.load_seat_records：只取净买入超 100 万（report.NET_BUY_MIN）的行；区别是同时保留
    buy/sell 双边金额供前端展示（信息展示非统计）。blocked（一字集合）
    用于逐笔标记。"""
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
        amt = row['buy_amt']
        # 净买入超门槛才计（口径同 report.build_stats_multi，report.NET_BUY_MIN）
        if (amt or 0) - (row['sell_amt'] or 0) <= report.NET_BUY_MIN:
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


def _seat(dept_code, anchor_raw):
    conn = _open_conn()
    try:
        _latest_date(conn)
        end = _checked_date(anchor_raw) if anchor_raw else None
        r_map = _r_view(_returns_cached(conn))
        b_set = _blocked_cached(conn)
        row = conn.execute(
            'SELECT dept_name FROM seats WHERE dept_code = ? LIMIT 1',
            (dept_code,)).fetchone()
        if row is None:
            raise ApiError('未找到 dept_code=%s 的席位' % dept_code, 404)
        dept_name = row['dept_name'] or dept_code
        recs = _seat_trades(conn, dept_code, r_map, end, b_set)
        stock_names = _stock_name_map(conn)
    finally:
        conn.close()

    for t in recs:
        if not t['name']:
            t['name'] = stock_names.get((t['trade_date'], t['code']), '')

    # 累计 + 近 SEAT_WINDOW 笔滚动（仅有效记录入窗），口径同 trend.seat_mode：
    # pending/一字（blocked）行沿用此前累计/滚动值，不进分母；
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
            w = 1 if trend.is_win(r) else 0
            wins += w
            r_sum += r
            hist.append(w)
        amt_sum += t['buy_amt'] or 0.0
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
    return {'dept_code': dept_code, 'dept_name': dept_name,
            'anchor': end,
            'range': {'first': recs[0]['trade_date'] if recs else None,
                      'last': recs[-1]['trade_date'] if recs else None},
            'summary': summary, 'trades': trades,
            'series': {'cum_win_rate': cum, 'roll20_win_rate': roll}}


def api_seat(params):
    dept_code = params.get('dept_code')
    if not dept_code:
        raise ApiError('缺少 dept_code 参数')
    anchor_raw = params.get('anchor') or ''
    return cached(('seat', dept_code, anchor_raw),
                  lambda: _seat(dept_code, anchor_raw))


# ---------- /api/overview ----------

def _agg_totals(agg):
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
        r_map = _r_view(_returns_cached(conn))
        b_map = _blocked_cached(conn)
        agg, _total, pending, blocked_n = report.build_stats_multi(
            conn, [cutoff], end=latest, r_map=r_map, blocked=b_map)[cutoff]
        t = _agg_totals(agg)
        buy = {'records': t['records'], 'valid': t['valid'],
               'wins': t['wins'], 'pending': pending, 'blocked': blocked_n,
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
            'buy': buy, 'pending': pending_days,
            'buy_blocked': buy['blocked']}


def api_overview(params):
    days = _param_int(params, 'days', 30, 1, 3650)
    return cached(('overview', days), lambda: _overview(days))


# ---------- /api/board ----------

def _board(anchor_raw):
    """最新一期龙虎榜：anchor 日每只上榜股票 + 买入席位（当日明细 + 全历史战绩）。

    anchor 默认取 stocks 表 MAX(trade_date)（榜单日），可显式传日期回看历史榜单。
    全历史战绩用 build_stats_multi(conn, [None], end=anchor)（买入侧、净买入
    >100万 口径），end=anchor 保证不把榜单日之后的席位记录算进来；且 r 取
    _r_map_asof（realized_on<=anchor 才计入，realized_on>anchor 的置 pending），
    保证不把榜单日之后才实现的跟风收益算进来（防未来数据）。conn 需带
    row_factory=sqlite3.Row（_open_conn 已设）。"""
    conn = _open_conn()
    try:
        latest = conn.execute('SELECT MAX(trade_date) FROM stocks').fetchone()[0]
        if latest is None:
            raise ApiError('库中无榜单数据，请先运行 fetch.py / backfill.py', 503)
        anchor = _checked_date(anchor_raw) if anchor_raw else latest
        r_map = _r_map_asof(_returns_cached(conn), anchor)
        b_map = _blocked_cached(conn)
        # 全历史战绩（end=anchor 截断：席位记录 trade_date<=anchor，r 仅计
        # realized_on<=anchor 的已实现记录）：既供席位明细展示，也供股票排序
        # （买入席位中全历史胜率最高者）
        agg_all = report.build_stats_multi(conn, [None], end=anchor,
                                           r_map=r_map, blocked=b_map)[None][0]

        # stocks 主键含 change_type：同一股同日可多条（多上榜原因），按 code 聚合
        # （涨跌幅/收盘价各条相同取首个非空；上榜原因去重后用「；」连接）
        stocks = {}
        for row in conn.execute(
                'SELECT code, name, change_rate, close_price, explanation '
                'FROM stocks WHERE trade_date = ? ORDER BY code', (anchor,)):
            st = stocks.setdefault(row['code'], {
                'code': row['code'], 'name': row['name'] or row['code'],
                'change_rate': None, 'close': None, 'explanations': [],
                'buy_total': 0.0, 'net_buy_total': 0.0, 'net_buy_side': 0.0,
                'wr_best': -1.0, 'wr_n': 0,
                'er_num': 0.0, 'er_den': 0.0,
                'seats': []})
            if st['change_rate'] is None:
                st['change_rate'] = row['change_rate']
            if st['close'] is None:
                st['close'] = row['close_price']
            expl = row['explanation'] or ''
            if expl and expl not in st['explanations']:
                st['explanations'].append(expl)

        # 全榜买入合计/净买入：SUM 覆盖该股当日全部席位（不筛净买入门槛）；
        # 席位明细只列净买入 > NET_BUY_MIN 的行（口径同胜率矩阵的买入侧）
        for row in conn.execute(
                'SELECT code, dept_code, dept_name, buy_amt, sell_amt '
                'FROM seats WHERE trade_date = ?', (anchor,)):
            st = stocks.get(row['code'])
            if st is None:
                continue   # seats 有而 stocks 无的脏数据（理论不发生），跳过
            buy = row['buy_amt'] or 0.0
            sell = row['sell_amt'] or 0.0
            st['buy_total'] += buy
            st['net_buy_total'] += buy - sell
            if buy - sell <= report.NET_BUY_MIN:
                continue
            st['net_buy_side'] += buy - sell
            a = agg_all.get(row['dept_code'])
            v = a['valid'] if a else 0
            st['seats'].append({
                'dept_code': row['dept_code'],
                'dept_name': row['dept_name'] or row['dept_code'],
                'buy_amt': round(buy, 2), 'sell_amt': round(sell, 2),
                'net': round(buy - sell, 2),
                'win_rate': (round(a['wins'] * 100.0 / v, 4)
                             if v else None),
                'valid': v, 'wins': a['wins'] if a else 0,
                'count': a['count'] if a else 0,
                'avg_r': (round(a['r_sum'] * 100.0 / v, 4) if v else None)})
            # 两个排序指标都在这里累积（有效样本>=20 才参与，避免小样本主导）：
            # ① wr_best：席位全历史胜率最高者（「席位胜率」列）
            # ② 期望跟风分：Σ(avg_r × 买入额)/Σ买入额，资金加权的期望收益率
            if v >= 20:
                wr = a['wins'] * 100.0 / v
                if wr > st['wr_best']:
                    st['wr_best'] = wr
                st['wr_n'] = st['wr_n'] + 1
                st['er_num'] += a['r_sum'] * 100.0 / v * buy
                st['er_den'] += buy
    finally:
        conn.close()

    rows = []
    for st in stocks.values():
        st['seats'].sort(key=lambda s: s['buy_amt'], reverse=True)
        st['explanation'] = '；'.join(st.pop('explanations'))
        for k in ('buy_total', 'net_buy_total', 'net_buy_side'):
            st[k] = round(st[k], 2)
        st['seat_wr_n'] = st.pop('wr_n')
        st['seat_wr'] = (round(st['wr_best'], 2)
                         if st['wr_best'] >= 0 else None)
        st['seat_exp_r'] = (round(st['er_num'] / st['er_den'], 2)
                            if st['er_den'] > 0 else None)
        rows.append(st)
    # 股票排序：主指标＝席位期望跟风分（资金加权期望收益率），次指标＝席位
    # 胜率最高者，再按当日净买入；无战绩的股票排后面。seat_exp_r 恰为 0.0
    # 时 `or -999` 会误降级，故显式判 None
    rows.sort(key=lambda s: (s['seat_exp_r'] is not None,
                             (s['seat_exp_r'] if s['seat_exp_r'] is not None
                              else -999.0),
                             s['seat_wr'] or 0,
                             s['net_buy_side']),
              reverse=True)
    return {'anchor': anchor, 'stocks': rows}


def api_board(params):
    anchor_raw = params.get('anchor') or ''
    return cached(('board', anchor_raw), lambda: _board(anchor_raw))


# ---------- /api/pairs ----------

def _pairs_core(end=None):
    """联动配对的中间结果（扫库一次），供 /api/pairs 渲染与 /api/signals 取
    强联动对共用，避免重复扫库。返回 (pairs, names, n_total)。

    end='YYYY-MM-DD' 时全链路（样本 SQL / freq / N / 配对分组与 last_date）
    只统计 trade_date <= end 的行（_signals 回看时传 end=anchor 防未来
    数据）；end=None 全库（/api/pairs 现状口径不变）。缓存键随 end 区分。

    口径（与用户验证过的分析一致）：
    - 样本 = seats 中净买入 buy_amt-IFNULL(sell_amt,0) > NET_BUY_MIN 的行；
    - 席位对 = 同 (trade_date, code) 下 dept_code 去重排序对 (a<b)；
    - 排除 dept_name 含 PAIR_EXCLUDE_KEYWORDS 的行不参与配对，但这些行仍
      计入 freq_x / N —— 随机基线保持全样本口径，与配对过滤解耦；
    - n = 共同出现的 (日期,股) 数，lift = n / (freq_a*freq_b/N)；
    - 胜场/有效样本/r 合计 = 共同记录中剔一字（blocked）且 r 非 None 的样本
      （胜 = r>0，trend.is_win），渲染成胜率/均值由 _pairs 完成；
    - 只保留 n >= PAIR_MIN_N 的对，按 (lift 降序, n 降序)。
    pairs 元素 {'a_code','b_code','n','lift'(round4),'wins','valid','r_sum',
    'last_date'}（不含席位名，names 单独给）。全库扫描约 0.5~0.8s，
    cached() TTL 缓存。席位名取该 dept_code 最近一次上榜的名字（SQLite
    裸列取自 MAX(trade_date) 那行，文档化行为，不随 end 截断——仅展示用）。"""
    conn = _open_conn()
    try:
        _latest_date(conn)
        r_map = _r_view(_returns_cached(conn))
        b_set = _blocked_cached(conn)
        q = ('SELECT trade_date, code, dept_code, dept_name FROM seats '
             'WHERE buy_amt - IFNULL(sell_amt, 0) > ?')
        args = [report.NET_BUY_MIN]
        if end:
            q += ' AND trade_date <= ?'
            args.append(end)
        rows = conn.execute(q, args).fetchall()
        names = {}
        # SQLite 裸列取自 MAX(trade_date) 那一行（文档化行为）：席位名取最近上榜名
        for dc, dn, _t in conn.execute(
                'SELECT dept_code, dept_name, MAX(trade_date) FROM seats '
                'GROUP BY dept_code'):
            names[dc] = dn or dc
    finally:
        conn.close()

    n_total = len(rows)   # N：全部净买入行数（含被排除席位，基线一致）
    freq = {}
    groups = {}
    for row in rows:
        dc = row['dept_code']
        dn = row['dept_name'] or ''
        freq[dc] = freq.get(dc, 0) + 1
        if any(k in dn for k in PAIR_EXCLUDE_KEYWORDS):
            continue   # 通道型席位不配对（其行已计入上面的 freq/N）
        groups.setdefault((row['trade_date'], row['code']), []).append(dc)

    # 同组内两两配对：[n, 最近联动日, 胜场, 有效样本, r 合计]
    pairs = {}
    for (td, code), dcs in groups.items():
        if len(dcs) < 2:
            continue
        dcs = sorted(set(dcs))
        key = (td, code)
        r = None if key in b_set else r_map.get(key)
        for i in range(len(dcs)):
            for j in range(i + 1, len(dcs)):
                pk = (dcs[i], dcs[j])
                p = pairs.get(pk)
                if p is None:
                    p = pairs[pk] = [0, td, 0, 0, 0.0]
                p[0] += 1
                if td > p[1]:
                    p[1] = td
                if r is not None:   # 一字（blocked）与 pending 不进胜率分母
                    p[3] += 1
                    if trend.is_win(r):
                        p[2] += 1
                    p[4] += r

    out = []
    for (a, b), (n, last, wins, valid, r_sum) in pairs.items():
        if n < PAIR_MIN_N:
            continue
        out.append({
            'a_code': a, 'b_code': b, 'n': n,
            'lift': round(n * n_total / (freq[a] * freq[b]), 4),
            'wins': wins, 'valid': valid, 'r_sum': r_sum,
            'last_date': last})
    out.sort(key=lambda p: (-p['lift'], -p['n']))
    return out, names, n_total


def _pairs():
    """联动席位对：同股同日共同净买入（>100万）的席位对（dept_code 排序对
    a<b）排行，口径见 _pairs_core（全库 end=None）；本函数只做渲染（席位
    名/联手胜率/均值），扫库与配对经 cached(('pairsCore','')) 复用
    （/api/signals 的 end=anchor 版本用另一份缓存，互不影响）。"""
    core, names, n_total = cached(('pairsCore', ''), lambda: _pairs_core())
    out = []
    for p in core:
        out.append({
            'a_code': p['a_code'], 'a_name': names.get(p['a_code'], p['a_code']),
            'b_code': p['b_code'], 'b_name': names.get(p['b_code'], p['b_code']),
            'n': p['n'], 'lift': p['lift'],
            'valid': p['valid'], 'wins': p['wins'],
            'win_rate': (round(p['wins'] * 100.0 / p['valid'], 4)
                         if p['valid'] else None),
            'avg_r': (round(p['r_sum'] * 100.0 / p['valid'], 4)
                      if p['valid'] else None),
            'last_date': p['last_date']})
    return {'n_total': n_total, 'min_n': PAIR_MIN_N, 'pairs': out}


def api_pairs(params):
    return cached(('pairs',), _pairs)


# ---------- /api/signals ----------

# 次日信号打分参数（口径已用真实数据验证过，照抄勿改）
SIGNAL_MIN_VALID = 5      # 胜率/期望分：席位全历史最小有效样本（不足不参与分子分母）
SIGNAL_MIN_FORM = 5       # 状态分：席位近20笔最小状态样本（不足不参与）
SIGNAL_PAIR_LIFT = 10.0   # 联动分：强联动对 lift 门槛（n>=PAIR_MIN_N 由配对口径保证）
SIGNAL_PAIR_STEP = 5.0    # 联动分：每个同现的强联动对得分
SIGNAL_PAIR_CAP = 10.0    # 联动分上限


def _limit_up_threshold(code, name):
    """T 日涨停判定阈值（%）：参照 report.py 的板块涨停阈值逻辑取近似
    （主板 10→9.7、创业板/科创板 20→19.7、北交所 30→29、ST 5→4.7，
    板块优先于 ST 同 report.py）。达到即视为 T 日涨停，T+1 大概率一字买不到。"""
    if code.startswith(('30', '68')):
        return 19.7
    if code.startswith(('92', '43', '83', '87', '88')):
        return 29.0
    if 'ST' in (name or ''):
        return 4.7
    return 9.7


def _seat_form_map(conn, dept_codes, r_map, b_map, end):
    """dept_code -> 席位近期状态（近 trend.SEAT_WINDOW=20 笔胜率，小数），
    仅返回状态样本达标的席位。

    近20笔口径：该席位全部净买入（>NET_BUY_MIN）记录按时间倒序，跳过 blocked
    （一字）与 r=None（pending）后取前 20 笔，r>0（trend.is_win）占比；状态
    样本 < SIGNAL_MIN_FORM 笔的席位不返回（不参与状态分）。end=anchor 截断
    （回看历史时同样防未来数据，与分量1的 build_stats_multi end=anchor 一致；
    调用方传 _r_map_asof 视图，realized_on>anchor 的 r 已置 None → pending）。
    一次扫库取齐全部待算席位，避免逐席位查询。"""
    recs = {}
    for td, code, dc in conn.execute(
            'SELECT trade_date, code, dept_code FROM seats '
            'WHERE trade_date <= ? AND buy_amt - IFNULL(sell_amt, 0) > ?',
            (end, report.NET_BUY_MIN)):
        if dc in dept_codes:
            recs.setdefault(dc, []).append((td, code))
    form = {}
    for dc, items in recs.items():
        items.sort(reverse=True)   # 时间倒序（同日内按 code 倒序，仅影响并列次序）
        wins = n = 0
        for td, code in items:
            if n >= trend.SEAT_WINDOW:
                break
            if (td, code) in b_map:
                continue
            r = r_map.get((td, code))
            if r is None:
                continue
            n += 1
            if trend.is_win(r):
                wins += 1
        if n >= SIGNAL_MIN_FORM:
            form[dc] = wins * 1.0 / n
    return form


def _signals(anchor_raw):
    """次日跟买信号：anchor 日（默认 stocks MAX(trade_date)，可回看历史榜单）
    每只上榜股票的综合跟买分，按分数降序。

    总分 100 = 胜率40 + 状态30 + 期望20 + 联动10（口径已用真实数据验证）：
    样本席位 = 该股 anchor 日净买入 buy_amt-IFNULL(sell_amt,0) > NET_BUY_MIN
    的 seats 行（买入额即该行 buy_amt，作各分量的加权权重）；「截至 anchor」
    双重截断防未来数据：席位记录 trade_date<=anchor，且 r 仅计
    realized_on<=anchor 的已实现记录（_r_map_asof，realized_on>anchor 置
    pending——r 约 T+2 才实现，榜单日当天看只有更早的记录已落地）；
    1) 胜率分 = 40×WR，WR = Σ(席位全历史胜率×买入额)/Σ买入额；全历史战绩取
       build_stats_multi(conn,[None],end=anchor)（上述双重截断），
       valid<SIGNAL_MIN_VALID 的席位不参与分子分母；
    2) 状态分 = 30×FR，FR = Σ(席位近20笔胜率×买入额)/Σ(状态可算席位买入额)，
       近20笔见 _seat_form_map（状态样本>=SIGNAL_MIN_FORM 才参与）；
    3) 期望分 = clamp(ER×100×10, ±20)，ER = Σ(席位全历史平均跟风 avg_r×买入额)
       /Σ买入额（与分量1同一份聚合、同一批席位）；
    4) 联动分 = min(强联动对同现数×SIGNAL_PAIR_STEP, SIGNAL_PAIR_CAP)，强联动
       对 = _pairs_core(end=anchor) 结果中 lift>=SIGNAL_PAIR_LIFT 且
       n>=PAIR_MIN_N 的对（回看时配对统计同样截至 anchor，防未来数据）；
       同现 = 对内两个 dept_code 都在该股 anchor 日净买入席位集合里。
    另输出 T 日涨幅/收盘价与 net_buy_side（样本席位净买入合计）；limit_up 为
    T 日涨停标记（阈值见 _limit_up_threshold → T+1 大概率一字买不到）；
    realized_r 为 (anchor,code) 已实现的跟风收益、realized_blocked 为其
    一字标记（有值才带，回看历史时对照信号对错；二者取全库现值、不受
    上述截断影响——回看的意义就是看未来结果）。全链路复用单例与 pairsCore
    缓存，冷路径 <2s。"""
    conn = _open_conn()
    try:
        latest = conn.execute('SELECT MAX(trade_date) FROM stocks').fetchone()[0]
        if latest is None:
            raise ApiError('库中无榜单数据，请先运行 fetch.py / backfill.py', 503)
        anchor = _checked_date(anchor_raw) if anchor_raw else latest
        r_full = _returns_cached(conn)
        r_map = _r_map_asof(r_full, anchor)
        b_map = _blocked_cached(conn)
        agg_all = report.build_stats_multi(conn, [None], end=anchor,
                                           r_map=r_map, blocked=b_map)[None][0]

        # 榜单股票元信息（同 _board：同股同日多行按 code 聚合，取首个非空值）
        stocks = {}
        for row in conn.execute(
                'SELECT code, name, change_rate, close_price FROM stocks '
                'WHERE trade_date = ? ORDER BY code', (anchor,)):
            st = stocks.setdefault(row['code'], {
                'code': row['code'], 'name': row['name'] or row['code'],
                'change_rate': None, 'close': None,
                'seats': [], 'net_buy_side': 0.0,
                'wr_num': 0.0, 'wr_den': 0.0, 'er_num': 0.0,
                'fr_num': 0.0, 'fr_den': 0.0})
            if st['change_rate'] is None:
                st['change_rate'] = row['change_rate']
            if st['close'] is None:
                st['close'] = row['close_price']

        # 样本席位（净买入 > NET_BUY_MIN）：分量1/3 的全历史战绩在此按买入额
        # 加权累积（wr_num/wr_den 同一批席位，er 复用 wr_den）
        for row in conn.execute(
                'SELECT code, dept_code, buy_amt, sell_amt FROM seats '
                'WHERE trade_date = ? AND buy_amt - IFNULL(sell_amt, 0) > ?',
                (anchor, report.NET_BUY_MIN)):
            st = stocks.get(row['code'])
            if st is None:
                continue   # seats 有而 stocks 无的脏数据（理论不发生）
            buy = row['buy_amt']
            st['seats'].append((row['dept_code'], buy))
            st['net_buy_side'] += buy - (row['sell_amt'] or 0.0)
            a = agg_all.get(row['dept_code'])
            if a and a['valid'] >= SIGNAL_MIN_VALID:
                st['wr_den'] += buy
                st['wr_num'] += a['wins'] / a['valid'] * buy
                st['er_num'] += a['r_sum'] / a['valid'] * buy

        # 分量2：席位近20笔状态（一次扫库取齐，end=anchor 防未来数据）
        form = _seat_form_map(
            conn, {dc for st in stocks.values() for dc, _b in st['seats']},
            r_map, b_map, anchor)
        # 分量4：强联动对（复用 _pairs_core 中间结果缓存，end=anchor 版本，
        # 不重复扫库且不引入 anchor 之后的联动数据）
        pairs_core = cached(('pairsCore', anchor),
                            lambda: _pairs_core(anchor))[0]
        strong = [frozenset((p['a_code'], p['b_code']))
                  for p in pairs_core if p['lift'] >= SIGNAL_PAIR_LIFT]
    finally:
        conn.close()

    rows = []
    for st in stocks.values():
        for dc, buy in st['seats']:
            f = form.get(dc)
            if f is not None:
                st['fr_den'] += buy
                st['fr_num'] += f * buy
        wr = st['wr_num'] / st['wr_den'] if st['wr_den'] > 0 else None
        fr = st['fr_num'] / st['fr_den'] if st['fr_den'] > 0 else None
        er = st['er_num'] / st['wr_den'] if st['wr_den'] > 0 else None
        seat_set = frozenset(dc for dc, _b in st['seats'])
        pairs_n = sum(1 for pk in strong if pk <= seat_set)
        s1 = 40.0 * wr if wr is not None else 0.0
        s2 = 30.0 * fr if fr is not None else 0.0
        s3 = (max(-20.0, min(20.0, er * 100.0 * 10.0))
              if er is not None else 0.0)
        s4 = min(pairs_n * SIGNAL_PAIR_STEP, SIGNAL_PAIR_CAP)
        rr_pair = r_full.get((anchor, st['code']))
        rr = rr_pair[0] if rr_pair is not None else None
        chg = st['change_rate']
        rows.append({
            'code': st['code'], 'name': st['name'],
            'change_rate': chg, 'close': st['close'],
            'score': round(s1 + s2 + s3 + s4, 2),
            'wr': round(wr * 100.0, 2) if wr is not None else None,
            'fr': round(fr * 100.0, 2) if fr is not None else None,
            'er': round(er * 100.0, 2) if er is not None else None,
            'pairs_n': pairs_n, 'seats_n': len(st['seats']),
            'net_buy_side': round(st['net_buy_side'], 2),
            'limit_up': (chg is not None
                         and chg >= _limit_up_threshold(st['code'], st['name'])),
            'realized_r': round(rr * 100.0, 4) if rr is not None else None,
            'realized_blocked': (anchor, st['code']) in b_map})
    rows.sort(key=lambda s: (-s['score'], -s['net_buy_side']))
    return {'anchor': anchor, 'stocks': rows}


def api_signals(params):
    anchor_raw = params.get('anchor') or ''
    return cached(('signals', anchor_raw), lambda: _signals(anchor_raw))


# ---------- HTTP 服务 ----------

API_ROUTES = {'matrix': api_matrix, 'seat': api_seat,
              'overview': api_overview, 'board': api_board,
              'pairs': api_pairs, 'signals': api_signals}


class Handler(BaseHTTPRequestHandler):
    server_version = 'StockTigerWeb/1.0'
    protocol_version = 'HTTP/1.1'

    def do_GET(self):
        self._handle(False)

    def do_HEAD(self):
        self._handle(True)

    def _handle(self, head_only):
        try:
            # Host 头校验：仅允许 localhost / 127.0.0.1 / 私网 IP，其余 403
            host = (self.headers.get('Host') or '').strip().lower()
            if not _host_allowed(host):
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
    print('  本机访问:   http://127.0.0.1:%d/' % PORT, flush=True)
    print('  本机 IP 访问/局域网: http://%s:%d/（以实际网卡 IP 为准）'
          % (socket.gethostbyname(socket.gethostname()), PORT), flush=True)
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
