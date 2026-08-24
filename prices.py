# -*- coding: utf-8 -*-
"""日K线抓取入库（多源故障转移：通达信TDX→腾讯→东财→搜狐），供"跟风收益"口径计算。

跟风收益 r = 榜单日 T 之后第 2 根日K收盘 / 第 1 根日K开盘 - 1
（跟风者最早 T+1 开盘买入、T+2 收盘卖出；用该股自身K线序列，停牌时第 1 根
=复牌那根，近似可接受）。

多源说明：任一源网络失败/被限流自动换下一源；某源返回空（确认无该码数据）
也换源再试（各源覆盖面不同）；全部源失败才算该码失败。
复权口径：通达信（首选，TCP 直连无限流）与搜狐均不复权，腾讯 qfq/东财
fqt=1 为前复权——正常时同一 code 全部历史由同一源写全；故障转移导致的
混用仅在除权日前后会引入缺口（已知取舍）。

用法:
  python3 prices.py --backfill          # stocks 全部去重 code，beg=库内最早交易日（量大，慎跑）
  python3 prices.py --date 2025-12-19   # 只拉该日上榜 code，beg=该日
"""
import argparse
import datetime
import json
import sys
import time

import requests

from common import RETRY_WAIT, TIMEOUT, connect, fmt_date, parse_date

END_FALLBACK = '20500101'     # end 用未来日期兜底，取到最新一根
CODE_SLEEP = 0.4              # 码间间隔秒（防限流）
FAIL_SLEEP = 3                # 单码失败后额外停顿秒
THROTTLE_N = 5                # 连续失败 N 码判定被限流
THROTTLE_SLEEP = 60           # 限流退避秒
HEADERS = {
    'User-Agent': ('Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
                   'AppleWebKit/537.36 (KHTML, like Gecko) '
                   'Chrome/120.0 Safari/537.36'),
}


def _norm_beg(beg):
    """兼容 YYYYMMDD / YYYY-MM-DD 两种格式，统一为 YYYYMMDD。"""
    return beg.replace('-', '')


def _trading_span_days(beg_fmt):
    """beg(YYYYMMDD) 至今的自然日跨度，用于估算请求根数。"""
    try:
        d0 = datetime.datetime.strptime(beg_fmt, '%Y%m%d').date()
    except ValueError:
        return 800
    return (datetime.date.today() - d0).days + 30


# ---------------------------------------------------------------- 数据源实现
# 每个 _fetch_xxx(code, beg) 返回升序 [(trade_date, open, close), ...]；
# 确认无数据返回 []；网络/解析异常 raise。

def _fetch_sohu(code, beg):
    """搜狐 hisHq：一次请求返回区间全部日K（GBK 编码），降序需反转。"""
    r = requests.get(
        'https://q.stock.sohu.com/hisHq',
        params={'code': 'cn_' + code, 'start': _norm_beg(beg), 'end': END_FALLBACK,
                'stat': '1', 'order': 'D', 'period': 'd'},
        timeout=TIMEOUT, headers=HEADERS)
    r.raise_for_status()
    data = json.loads(r.content.decode('gbk', 'replace'))
    rows = data[0].get('hq') if data else None
    if not rows:
        return []
    # hq 行 = [日期, 开, 收, 涨跌, 涨跌幅, 低, 高, ...]
    return [(p[0], float(p[1]), float(p[2])) for p in reversed(rows)]


def _fetch_sina(code, beg):
    """新浪 CN_MarketDataService：datalen 根近期日K（升序，不复权），客户端过滤起点。"""
    beg_fmt = _norm_beg(beg)
    datalen = min(1023, max(30, int(_trading_span_days(beg_fmt) * 0.75) + 10))
    symbol = ('sh' if code[:1] in ('6', '9') else 'sz') + code
    for m in (symbol, ('sz' if symbol[:2] == 'sh' else 'sh') + code):
        r = requests.get(
            'https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData',
            params={'symbol': m, 'scale': '240', 'ma': 'no', 'datalen': datalen},
            timeout=TIMEOUT, headers=HEADERS)
        r.raise_for_status()
        rows = json.loads(r.text)
        if rows:
            return [(p['day'], float(p['open']), float(p['close']))
                    for p in rows if p['day'].replace('-', '') >= beg_fmt]
    return []


def _fetch_tencent(code, beg):
    """腾讯 ifzq：param 序列串，qfq 前复权，市场前缀猜错换另一个。"""
    beg_fmt = _norm_beg(beg)
    count = min(640, max(20, _trading_span_days(beg_fmt)))
    first = 'sh' if code[:1] in ('6', '9') else 'sz'
    for m in (first, 'sz' if first == 'sh' else 'sh'):
        r = requests.get(
            'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get',
            params={'param': '%s%s,day,%s,2050-01-01,%d,qfq'
                    % (m, code, beg_fmt[:4] + '-' + beg_fmt[4:6] + '-' + beg_fmt[6:], count)},
            timeout=TIMEOUT, headers=HEADERS)
        r.raise_for_status()
        data = (r.json().get('data') or {}).get('%s%s' % (m, code)) or {}
        rows = data.get('qfqday') or data.get('day') or []
        if rows:
            return [(p[0], float(p[1]), float(p[2])) for p in rows]
    return []


def _fetch_east(code, beg):
    """东财 push2his：secid 市场号猜错换另一个。"""
    first = '1' if code[:1] in ('6', '9') else '0'
    for m in (first, '0' if first == '1' else '1'):
        r = requests.get(
            'https://push2his.eastmoney.com/api/qt/stock/kline/get',
            params={'secid': '%s.%s' % (m, code),
                    'fields1': 'f1,f2,f3,f4,f5,f6',
                    'fields2': 'f51,f52,f53,f54,f55,f56,f57,f58',
                    'klt': '101', 'fqt': '1',
                    'beg': _norm_beg(beg), 'end': END_FALLBACK},
            timeout=TIMEOUT, headers=HEADERS)
        r.raise_for_status()
        klines = (r.json().get('data') or {}).get('klines') or []
        if klines:
            return [(p[0], float(p[1]), float(p[2]))
                    for p in (line.split(',') for line in klines)]
    return []


# ---------------------------------------------------------------- 通达信（pytdx）
# TCP 直连行情服务器，无限流/风控，长连接跨码复用；单次请求上限约 800 根。
# 注意：TDX 日K为不复权数据，与腾讯/东财的前复权口径不同——正常情况下同一
# code 的全部历史由同一源写全，混用仅在故障转移时短暂发生。

TDX_HOSTS = [
    ('115.238.90.165', 7709),
    ('119.147.212.81', 7709),
    ('180.153.18.170', 7709),
    ('124.71.187.122', 7709),
    ('101.227.73.20', 7709),
    ('122.51.120.217', 7709),
]
TDX_BATCH = 800               # 单次 get_security_bars 最大根数
_tdx_state = {'api': None, 'host_idx': 0, 'budget': 0}


def _tdx_disconnect():
    """断开 TDX 长连接并清理状态（幂等）。"""
    api = _tdx_state['api']
    _tdx_state['api'] = None
    if api is not None:
        try:
            api.disconnect()
        except Exception:
            pass


def _tdx_connect():
    """从 host_idx 起连第一台可用主机（最多消耗 budget 台，防单次调用拖死在
    死主机上）；成功后 host_idx 前移指向下一台（供下次轮换）。全失败 raise
    RuntimeError，由 fetch_klines 换下一源。"""
    try:
        from pytdx.hq import TdxHq_API      # 延迟导入：未安装时降级换源
    except ImportError:
        raise RuntimeError('未安装 pytdx（pip install pytdx），TDX 源不可用')
    last_host = None
    while _tdx_state['budget'] > 0:
        _tdx_state['budget'] -= 1
        idx = _tdx_state['host_idx'] % len(TDX_HOSTS)
        _tdx_state['host_idx'] = idx + 1
        host, port = TDX_HOSTS[idx]
        last_host = '%s:%d' % (host, port)
        api = TdxHq_API()
        try:
            ok = api.connect(host, port)
        except Exception:
            ok = False
        if ok:
            _tdx_state['api'] = api
            print('TDX 已连接 %s:%d' % (host, port), file=sys.stderr)
            return api
        try:
            api.disconnect()
        except Exception:
            pass
    raise RuntimeError('TDX 主机均连接失败（最后尝试 %s）' % last_host)


def _tdx_bars(market, code, start, count):
    """单次取K；请求异常视为连接失效 → 断开后经 _tdx_connect 轮换到下一台主机。"""
    last_err = None
    for _ in range(2):
        api = _tdx_state['api'] or _tdx_connect()
        try:
            return api.get_security_bars(9, market, code, start, count) or []
        except Exception as e:
            last_err = e
            _tdx_disconnect()
    raise RuntimeError('get_security_bars 失败: %s' % last_err)


def _fetch_tdx(code, beg):
    """通达信 pytdx 日K（不复权）：长连接复用 + 分页拉满 beg 至今区间。

    分页：start=0 为最新一根往前数 TDX_BATCH 根（批内升序）；若最早一根仍晚于
    beg 且整批返回，继续 start+=len 往更早翻页。北交所等无数据的码返回 []，
    由 fetch_klines 换下一源兜底。"""
    beg_fmt = _norm_beg(beg)
    market = 1 if code[:1] in ('6', '9') else 0   # 1=沪 0=深；北交所归沪但查无数据
    _tdx_state['budget'] = 2     # 本次调用最多尝试 2 台主机
    rows = []
    start = 0
    for _ in range(100):         # 硬上限 8 万根，防异常服务端死循环
        bars = _tdx_bars(market, code, start, TDX_BATCH)
        if not bars:
            break
        rows.extend(bars)
        earliest = bars[0]['datetime'][:10].replace('-', '')
        if earliest <= beg_fmt or len(bars) < TDX_BATCH:
            break
        start += len(bars)
    out, seen = [], set()
    for b in rows:               # 跨批可能重叠，按日期去重
        d = b['datetime'][:10]
        if d in seen or d.replace('-', '') < beg_fmt or not b['open'] or not b['close']:
            continue
        seen.add(d)
        out.append((d, float(b['open']), float(b['close'])))
    out.sort(key=lambda p: p[0])
    return out


SOURCES = [
    ('tdx', _fetch_tdx),           # 通达信 TCP 长连接首选（不复权）
    ('tencent', _fetch_tencent),   # ifzq qfq 前复权
    ('east', _fetch_east),         # push2his fqt=1 前复权
    ('sohu', _fetch_sohu),         # 不复权 HTTP 兜底（覆盖北交所等 TDX 无数据码）
]


def fetch_klines(code, beg):
    """多源故障转移拉单码日K，返回升序 [(trade_date, open, close), ...]。

    逐源尝试（每源 1 次，不加内部重试——外层 ensure_prices 的退避兜底）：
    某源异常（网络/限流/解析）→ 换下一源；某源确认无数据（返回 []）→
    也换源再试（覆盖面差异）；全部源失败 raise RuntimeError，
    全部源均确认无数据则返回 []。"""
    empties, errors = [], []
    for name, fn in SOURCES:
        try:
            rows = fn(code, beg)
            if rows:
                return rows
            empties.append(name)          # 该源确认无此码，换下一源
        except Exception as e:
            errors.append('%s:%s' % (name, e))
            time.sleep(RETRY_WAIT)
    if errors:
        raise RuntimeError('全部数据源失败 [%s]' %
                           '; '.join(errors + ['%s:无数据' % n for n in empties]))
    return []


def ensure_prices(conn, codes, beg, progress_every=0):
    """逐码拉日K INSERT OR REPLACE 入 prices 表（幂等可重跑）。

    单码失败（内部重试后）跳过并计入 failed，不中断整体；码间 sleep CODE_SLEEP。
    progress_every>0 时每 N 码打一行进度。返回统计 (成功, 跳过-无K线, 失败)。"""
    seen = set()
    uniq = [c for c in codes if not (c in seen or seen.add(c))]
    ok = skipped = failed = 0
    consec_fail = 0
    try:
        for i, code in enumerate(uniq, 1):
            try:
                rows = fetch_klines(code, beg)
            except Exception as e:
                failed += 1
                consec_fail += 1
                print('警告: %s K线拉取失败: %s' % (code, e), file=sys.stderr)
                time.sleep(FAIL_SLEEP)
                if consec_fail >= THROTTLE_N:
                    print('连续 %d 码失败，疑似限流，退避 %ds...'
                          % (consec_fail, THROTTLE_SLEEP), file=sys.stderr)
                    time.sleep(THROTTLE_SLEEP)
                    consec_fail = 0
            else:
                consec_fail = 0
                if rows:
                    with conn:
                        conn.executemany(
                            'INSERT OR REPLACE INTO prices VALUES (?,?,?,?)',
                            [(code, d, o, c) for (d, o, c) in rows])
                    ok += 1
                else:
                    skipped += 1
                    print('跳过 %s: 全部数据源均无K线数据' % code, file=sys.stderr)
            if progress_every and i % progress_every == 0:
                print('进度: %d/%d 码（成功 %d / 跳过 %d / 失败 %d）'
                      % (i, len(uniq), ok, skipped, failed))
            time.sleep(CODE_SLEEP)
    finally:
        _tdx_disconnect()        # TDX 长连接收尾（未用到时为空操作）
    return ok, skipped, failed


def main():
    ap = argparse.ArgumentParser(
        description='日K线抓取入库（prices 表，供跟风收益计算，多源故障转移）')
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument('--backfill', action='store_true',
                   help='stocks 全部去重 code 回填，beg=库内最早交易日（量大，慎跑）')
    g.add_argument('--date', help='只拉该日上榜 code，beg=该日，格式 YYYY-MM-DD')
    args = ap.parse_args()

    conn = connect()
    try:
        if args.backfill:
            beg = conn.execute('SELECT MIN(trade_date) FROM stocks').fetchone()[0]
            if beg is None:
                sys.exit('stocks 表为空，请先运行 fetch.py / backfill.py')
            codes = [r[0] for r in conn.execute(
                'SELECT DISTINCT code FROM stocks ORDER BY code')]
        else:
            try:
                beg = fmt_date(parse_date(args.date))
            except ValueError:
                sys.exit('日期格式错误，应为 YYYY-MM-DD: %s' % args.date)
            codes = [r[0] for r in conn.execute(
                'SELECT DISTINCT code FROM stocks WHERE trade_date=? '
                'ORDER BY code', (beg,))]
            if not codes:
                print('%s 无上榜记录' % beg)
                return
        print('共 %d 个 code，K线起始日 %s' % (len(codes), beg))
        ok, skipped, failed = ensure_prices(
            conn, codes, beg, progress_every=50 if args.backfill else 0)
    finally:
        conn.close()
    print('K线入库完成: 成功 %d / 跳过 %d / 失败 %d' % (ok, skipped, failed))


if __name__ == '__main__':
    main()
