# -*- coding: utf-8 -*-
"""日K线抓取入库（多源故障转移：腾讯→东财，均前复权），供"跟风收益"口径计算。

跟风收益 r = 榜单日 T 之后第 2 根日K收盘 / 第 1 根日K开盘 - 1
（跟风者最早 T+1 开盘买入、T+2 收盘卖出；用该股自身K线序列，停牌时第 1 根
=复牌那根，近似可接受）。

多源说明：任一源网络失败/被限流自动换下一源；某源返回空（确认无该码数据）
也换源再试（各源覆盖面不同）；全部源失败才算该码失败。
复权口径：默认链只用前复权源（腾讯 qfq / 东财 fqt=1）——搜狐/新浪均为
不复权源，与前者混用会让两日间恰逢除权除息的 r 被除权缺口污染（口径不一致
无法比）；两个不复权源实现保留在下方，必要时可手工加回 SOURCES 应急。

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


SOURCES = [
    # 复权口径必须统一为前复权（r = 后一根收/前一根开，除权日会引入缺口）：
    # sohu/sina 不复权，不进默认链（实现保留在上方备用，应急时可加回）
    ('tencent', _fetch_tencent),   # ifzq qfq 前复权
    ('east', _fetch_east),         # push2his fqt=1 前复权
]


def fetch_klines(code, beg):
    """多源故障转移拉单码日K，返回升序 [(trade_date, open, close), ...]。

    逐源尝试（每源 1 次，不加内部重试——外层 ensure_prices 的退避兜底）：
    某源异常（网络/限流/解析）→ 换下一源；某源确认无数据 → 也换源再试
    （覆盖面差异）；全部源失败 raise RuntimeError。"""
    errs = []
    for name, fn in SOURCES:
        try:
            return fn(code, beg)
        except Exception as e:
            errs.append('%s:%s' % (name, e))
            time.sleep(RETRY_WAIT)
    raise RuntimeError('全部数据源失败 [%s]' % '; '.join(errs))


def ensure_prices(conn, codes, beg, progress_every=0):
    """逐码拉日K INSERT OR REPLACE 入 prices 表（幂等可重跑）。

    单码失败（内部重试后）跳过并计入 failed，不中断整体；码间 sleep CODE_SLEEP。
    progress_every>0 时每 N 码打一行进度。返回统计 (成功, 跳过-无K线, 失败)。"""
    seen = set()
    uniq = [c for c in codes if not (c in seen or seen.add(c))]
    ok = skipped = failed = 0
    consec_fail = 0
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
