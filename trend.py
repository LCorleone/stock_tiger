# -*- coding: utf-8 -*-
"""席位胜率趋势：单席位时间序列 / 头部席位滚动胜率矩阵。

用法:
  python3 trend.py --seat 茅台路 --side buy        # 模糊匹配席位名，输出逐笔时间序列
  python3 trend.py --top 8 --side buy --min-count 10 --window 30 --freq month

滚动/累计胜率均在 Python 内按 trade_date 排序遍历计算，不依赖 SQL 窗口函数。
"""
import argparse
import bisect
import sqlite3
import sys
from collections import deque

from common import connect, parse_date
from report import (_pad, _w, build_stats, fmt_amt, get_blocked,
                     get_returns, min_count_type, rank_rows)

SEAT_WINDOW = 20   # 单席位模式滚动窗口（笔）
IDX_W = 17         # 矩阵列宽：序号 1 + 席位名 16（即 8 个 CJK 字符宽度）
DATE_W = 12        # 矩阵行首采样日宽度


def is_win(side, r):
    """跟风收益口径：买入榜胜 = r>0，卖出榜胜 = r<0（卖对=卖出后下跌）。"""
    return (side == 'buy' and r > 0) or (side == 'sell' and r < 0)


def find_seats(conn, keyword):
    """席位名子串模糊匹配（大小写不敏感）。
    返回 {dept_name: {'codes': [dept_code...], 'n': 记录数}}。"""
    kw = keyword.lower()
    by_name = {}
    for row in conn.execute(
            'SELECT dept_code, dept_name, COUNT(*) AS n FROM seats '
            'GROUP BY dept_code, dept_name'):
        name = row['dept_name'] or ''
        if kw in name.lower():
            d = by_name.setdefault(name, {'codes': [], 'n': 0})
            d['codes'].append(row['dept_code'])
            d['n'] += row['n']
    return by_name


def load_seat_records(conn, side, r_map, dept_codes, blocked=None):
    """某席位（可多个 dept_code）在指定 side 榜上的记录，按 (日期, 代码) 升序。

    blocked: buy 侧传入 get_blocked 结果，逐笔标记 blocked（一字，买不到，
    不进滚动/累计胜率）；sell 侧无需传入（涨停卖出仍可成交）。"""
    if blocked is None:
        blocked = set()
    q = ('SELECT trade_date, code, name, buy_amt, sell_amt FROM seats '
         'WHERE dept_code IN (%s)' % ','.join('?' * len(dept_codes)))
    recs = []
    for row in conn.execute(q, list(dept_codes)):
        amt = row['buy_amt'] if side == 'buy' else row['sell_amt']
        if not amt or amt <= 0:
            continue
        recs.append({'date': row['trade_date'], 'code': row['code'],
                     'name': row['name'] or '', 'amt': amt,
                     'r': r_map.get((row['trade_date'], row['code'])),
                     'blocked': (row['trade_date'], row['code']) in blocked})
    recs.sort(key=lambda r: (r['date'], r['code']))
    return recs


def _stock_name_map(conn):
    """(trade_date, code) -> 股票名。seats.name 历史数据为空，从 stocks 表补齐（只读）。"""
    names = {}
    for row in conn.execute(
            'SELECT trade_date, code, MAX(name) AS name FROM stocks '
            'GROUP BY trade_date, code'):
        names[(row['trade_date'], row['code'])] = row['name'] or ''
    return names


def seat_mode(conn, args):
    by_name = find_seats(conn, args.seat)
    if not by_name:
        sys.exit('未找到席位名包含 "%s" 的记录' % args.seat)
    if len(by_name) > 1:
        print('"%s" 匹配到 %d 个席位，请用更精确的关键词后重试：'
              % (args.seat, len(by_name)))
        for name, d in sorted(by_name.items(), key=lambda kv: -kv[1]['n']):
            print('  %s（%d 条记录）' % (name, d['n']))
        sys.exit(1)
    name, d = list(by_name.items())[0]

    side_name = '买入' if args.side == 'buy' else '卖出'
    r_map = get_returns(conn)
    blocked = get_blocked(conn) if args.side == 'buy' else set()
    recs = load_seat_records(conn, args.side, r_map, d['codes'], blocked)
    stock_names = _stock_name_map(conn)
    for r in recs:
        if not r['name']:
            r['name'] = stock_names.get((r['date'], r['code']), '')

    # 逐笔遍历：累计(有效/胜) + 近 SEAT_WINDOW 笔滚动（仅有效记录入窗）；
    # buy 侧一字（blocked）与 pending 同等待遇：不进累计/滚动，行内沿用此前值
    window = SEAT_WINDOW
    hist = deque(maxlen=window)
    valid = wins = blocked_n = 0
    annotated = []
    for r in recs:
        if r['blocked']:
            blocked_n += 1
        elif r['r'] is not None:
            valid += 1
            w = 1 if is_win(args.side, r['r']) else 0
            wins += w
            hist.append(w)
        # pending/一字行沿用此前累计/滚动值（尚无有效记录则显示 -）
        annotated.append((r, wins, valid, sum(hist), len(hist)))

    amt_col = '买入额' if args.side == 'buy' else '卖出额'
    header = (_pad('#', 4) + _pad('日期', 11) + _pad('代码', 8) + _pad('股票名', 10)
              + _pad(amt_col, 9) + _pad('跟风%', 8) + _pad('胜负', 5)
              + _pad('累计胜率%', 10) + '近%d笔胜率' % window)
    print('席位: %s（%s榜，dept_code=%s，共 %d 条记录）'
          % (name, side_name, ','.join(d['codes']), len(recs)))
    print(header)
    print('-' * _w(header))
    for i, (r, cw, cn, rw, rn) in enumerate(annotated, 1):
        if r['blocked']:
            r_s = ('%+.2f' % (r['r'] * 100) if r['r'] is not None else '-')
            mark = '一字'
        elif r['r'] is None:
            r_s, mark = '-', '-'
        else:
            r_s = '%+.2f' % (r['r'] * 100)
            mark = '胜' if is_win(args.side, r['r']) else '负'
        cum_s = '%.1f' % (cw * 100.0 / cn) if cn else '-'
        if not rn:
            roll_s = '-'
        elif rn < window:
            roll_s = '%d/%d' % (rw, rn)     # 窗口未满：显示 胜/样本
        else:
            roll_s = '%.1f' % (rw * 100.0 / rn)
        print(_pad(str(i), 4) + _pad(r['date'], 11) + _pad(r['code'], 8)
              + _pad(r['name'], 10) + _pad(fmt_amt(r['amt']), 9) + _pad(r_s, 8)
              + _pad(mark, 5) + _pad(cum_s, 10) + roll_s)
    print('-' * _w(header))
    cum_total = ('%.1f%%（%d/%d）' % (wins * 100.0 / valid, wins, valid)
                 if valid else '-')
    if len(hist) == window:
        roll_total = '%.1f%%（%d/%d）' % (sum(hist) * 100.0 / window,
                                          sum(hist), window)
    elif hist:
        roll_total = '%d/%d（窗口未满）' % (sum(hist), len(hist))
    else:
        roll_total = '-'
    print('汇总：共 %d 笔（有效 %d，pending %d%s）｜ 累计胜率 %s ｜ 近%d笔滚动 %s'
          % (len(recs), valid, len(recs) - valid - blocked_n,
             ('，一字 %d' % blocked_n) if args.side == 'buy' else '',
             cum_total, window, roll_total))
    print('说明：跟风%% = T+1开盘买入、T+2收盘卖出的收益%%（基于 prices 日K前复权）；'
          '滚动列窗口满 %d 笔时显示胜率%%，未满显示 胜/样本（如 5/8）；pending 行沿用此前累计值%s'
          % (window,
             '；一字 = T+1开盘≈涨停（跟风买不到），不计入胜率'
             if args.side == 'buy' else ''))


def _sample_dates(all_dates, freq):
    """按自然月/ISO 周分组，取每组最后一个交易日为采样日，升序返回。"""
    groups = {}
    for ds in sorted(all_dates):
        d = parse_date(ds)
        key = (d.year, d.month) if freq == 'month' else d.isocalendar()[:2]
        groups[key] = ds
    return [groups[k] for k in sorted(groups)]


def matrix_mode(conn, args):
    side_name = '买入' if args.side == 'buy' else '卖出'
    agg, _total, _pending, _blocked = build_stats(conn, args.side)
    rows = rank_rows(agg, args.min_count, args.top)
    if not rows:
        sys.exit('没有有效样本 >= %d 的席位' % args.min_count)

    r_map = get_returns(conn)
    blocked = get_blocked(conn) if args.side == 'buy' else set()
    series = []
    all_dates = set()
    for a in rows:
        recs = load_seat_records(conn, args.side, r_map, [a['code']], blocked)
        dates, wins = [], []
        for r in recs:
            all_dates.add(r['date'])
            if r['r'] is not None and not r['blocked']:
                dates.append(r['date'])
                wins.append(1 if is_win(args.side, r['r']) else 0)
        series.append({'name': a['name'], 'dates': dates, 'wins': wins})
    if not all_dates:
        sys.exit('选中席位在 %s 榜上无记录' % side_name)

    freq_name = '月' if args.freq == 'month' else '周'
    sample = _sample_dates(all_dates, args.freq)

    print('席位滚动胜率矩阵 ｜ %s榜 ｜ 滚动窗口=%d 笔 ｜ 按%s采样（采样日=区间内最后一个交易日）'
          % (side_name, args.window, freq_name))
    print('入选：当前累计胜率前 %d（要求有效样本 >= %d）' % (len(rows), args.min_count))
    header = _pad('采样日', DATE_W)
    for i, s in enumerate(series, 1):
        header += ' ' + _pad('%d%s' % (i, s['name']), IDX_W)
    print(header)
    print('-' * _w(header))
    for sd in sample:
        line = _pad(sd, DATE_W)
        for s in series:
            i = bisect.bisect_right(s['dates'], sd)
            if i < args.window:
                cell = '·'                     # 有效样本不足窗口
            else:
                seg = s['wins'][i - args.window:i]
                cell = '%.1f' % (sum(seg) * 100.0 / args.window)
            line += ' ' + cell.rjust(IDX_W)
        print(line)
    print('-' * _w(header))
    print('图例（列序号 -> 席位全名）：')
    for i, s in enumerate(series, 1):
        print('  %d  %s（有效样本 %d）' % (i, s['name'], len(s['wins'])))
    print('说明：单元格 = 该席位截至采样日的近 %d 笔滚动胜率%%；· = 有效样本不足 %d 笔'
          % (args.window, args.window))


def main():
    ap = argparse.ArgumentParser(description='席位胜率趋势')
    ap.add_argument('--seat', help='席位名子串（模糊匹配），输出该席位逐笔时间序列')
    ap.add_argument('--top', type=int, help='按累计胜率取前 N 席位，输出滚动胜率矩阵')
    ap.add_argument('--side', choices=['buy', 'sell'], default='buy',
                    help='buy=买入榜，sell=卖出榜，默认 buy')
    ap.add_argument('--min-count', type=min_count_type, default=10,
                    help='矩阵模式：入选席位最小有效样本数，默认 10')
    ap.add_argument('--window', type=int, default=30,
                    help='矩阵模式：滚动窗口笔数，默认 30')
    ap.add_argument('--freq', choices=['month', 'week'], default='month',
                    help='矩阵模式：采样频率，默认 month')
    args = ap.parse_args()

    if not args.seat and not args.top:
        ap.error('需要 --seat <席位名关键词> 或 --top <N> 之一')
    if args.seat and args.top:
        ap.error('--seat 与 --top 只能二选一')

    conn = connect()
    conn.row_factory = sqlite3.Row
    try:
        if args.seat:
            seat_mode(conn, args)
        else:
            matrix_mode(conn, args)
    finally:
        conn.close()


if __name__ == '__main__':
    main()
