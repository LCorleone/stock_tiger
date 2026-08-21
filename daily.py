# -*- coding: utf-8 -*-
"""当日快照：生成 reports/<最新交易日>.txt，含「多窗口胜率矩阵」与「累计榜」两张表。

表1 多窗口胜率矩阵：行=席位，列=近30天/近90天/近半年/近1年/累计，
  单元格=胜率%(有效次数)，窗口有效样本<3 显示 ·；
  入选与排序：近30天窗口有效样本>=min_count，按近30天胜率降序，取前 top。
表2 累计榜：全历史统计，口径与 report.py 相同。

用法:
  python3 daily.py                                # 默认买入榜、近30天有效样本>=20、前30
  python3 daily.py --side sell --min-count 3 --top 20

fetch.py 每日抓取入库成功后会自动调用 generate() 生成快照（失败仅警告）。
"""
import argparse
import datetime
import os
import sqlite3
from datetime import timedelta

from common import connect, fmt_date, parse_date
from report import (NAME_W, _pad, _w, build_stats_multi, min_count_type,
                    n_qualified, rank_rows, render_rows)

REPORT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'reports')

# (自然日窗口N, 列名)：窗口 = 锚点日往前推 N 个自然日（trade_date >= anchor-N）
WINDOWS = [(30, '近30天'), (90, '近90天'), (180, '近半年'), (365, '近1年')]
MIN_CELL = 3    # 窗口内有效样本低于此数显示 ·
WIN_W = 12      # 窗口列宽（容纳 "100.0 (999)"）
ALL_W = 14      # 累计列宽（容纳 "100.0 (9999)"）


def _cell(a):
    """窗口单元格：胜率%(有效次数)；该窗口无统计或有效样本<MIN_CELL 显示 ·。"""
    if a is None or a['valid'] < MIN_CELL:
        return '·'
    return '%.1f (%d)' % (a['wins'] / a['valid'] * 100, a['valid'])


def render_matrix(rows):
    """渲染多窗口胜率矩阵，返回行列表（首行为表头）。

    rows: 每席位的统计元组 [近30天, 近90天, 近半年, 近1年, 累计]，
    与 WINDOWS 顺序对应；末位为全历史（None 表示该窗口无该席位记录）。
    """
    header = (_pad('#', 4) + _pad('营业部/席位', NAME_W) + '  '
              + ''.join(_pad(label, WIN_W) for _n, label in WINDOWS)
              + _pad('累计', ALL_W))
    lines = [header, '-' * _w(header)]
    for i, cells in enumerate(rows, 1):
        lines.append(_pad(str(i), 4) + _pad(cells[0]['name'], NAME_W) + '  '
                     + ''.join(_pad(_cell(a), WIN_W) for a in cells[:-1])
                     + _pad(_cell(cells[-1]), ALL_W))
    return lines


def generate(side='buy', min_count=20, top=30, anchor=None, out_dir=REPORT_DIR):
    """生成快照文件，返回 (路径, 全文)。库中无席位数据时抛 RuntimeError。

    anchor: 快照基准交易日，默认取库内最新交易日。表1 各窗口以 anchor 往前推
    30/90/180/365 个自然日为下界，行筛选与排序均基于近30天窗口；表2 为
    anchor 及之前的全历史累计榜。"""
    conn = connect()
    conn.row_factory = sqlite3.Row
    try:
        latest = conn.execute('SELECT MAX(trade_date) FROM seats').fetchone()[0]
        if latest is None:
            raise RuntimeError('库中无席位数据，请先运行 fetch.py / backfill.py')
        if anchor is None:
            anchor = latest
        anchor_d = parse_date(anchor)
        cutoffs = [fmt_date(anchor_d - timedelta(days=n)) for n, _label in WINDOWS]
        first_all = conn.execute(
            'SELECT MIN(trade_date) FROM seats WHERE trade_date <= ?',
            (anchor,)).fetchone()[0] or anchor
        # 各窗口 + 全历史一次扫描算完：cutoffs[0]=近30天 用于入选排序，None=累计
        stats = build_stats_multi(conn, side, cutoffs + [None], end=anchor)
    finally:
        conn.close()

    agg_recent, total_recent, pending_recent, blocked_recent = stats[cutoffs[0]]
    agg_all, total_all, pending_all, blocked_all = stats[None]

    seats = rank_rows(agg_recent, min_count, top)
    matrix_rows = [[a]
                   + [stats[c][0].get(a['code']) for c in cutoffs[1:]]
                   + [agg_all.get(a['code'])]
                   for a in seats]

    side_name = '买入' if side == 'buy' else '卖出'
    win_cond = ('跟风收益 > 0（T+1开盘买入、T+2收盘卖出）' if side == 'buy'
                else '跟风收益 < 0（卖出后下跌即卖对）')
    # 一字（T+1开盘≈涨停，买不到）仅 buy 侧剔除计数，sell 侧不受影响
    blk = side == 'buy'
    blk_recent = ('，开盘≈涨停(买不到) %d（T+1开盘即≈涨停，跟风买不到，未计入买入胜率）'
                  % blocked_recent) if blk else ''
    blk_all = ('，开盘≈涨停(买不到) %d' % blocked_all) if blk else ''
    gen_time = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    lines = []
    lines.append('龙虎榜席位快照 %s（%s榜）' % (anchor, side_name))
    lines.append('生成时间: %s ｜ 锚点日: %s ｜ side: %s ｜ 筛选: 近30天窗口有效样本>=%d、前 %d 名'
                 % (gen_time, anchor, side, min_count, top))
    lines.append('')
    lines.append('====== 表1 多窗口胜率矩阵（按近30天胜率降序）======')
    lines.append('窗口下界: ' + ' ｜ '.join(
        '%s %s' % (label, c) for (_n, label), c in zip(WINDOWS, cutoffs))
        + ' ｜ 累计 %s（全历史）' % first_all)
    lines.append('近30天窗口: %s榜记录 %d 条，pending %d%s；有效样本>=%d 的席位 %d 个，显示前 %d'
                 % (side_name, total_recent, pending_recent, blk_recent,
                    min_count, n_qualified(agg_recent, min_count), top))
    if matrix_rows:
        lines.extend(render_matrix(matrix_rows))
    else:
        lines.append('（近30天窗口无有效样本>=%d 的席位）' % min_count)
    lines.append('口径: 单元格 = 胜率%%(有效次数)；胜 = %s；· = 该窗口有效样本<%d'
                 % (win_cond, MIN_CELL))
    lines.append('')
    lines.append('====== 表2 累计榜（%s ~ %s）======' % (first_all, anchor))
    lines.append('%s榜记录 %d 条，pending %d%s；有效样本>=%d 的席位 %d 个'
                 % (side_name, total_all, pending_all, blk_all, min_count,
                    n_qualified(agg_all, min_count)))
    lines.extend(render_rows(rank_rows(agg_all, min_count, top), side))
    lines.append('')
    lines.append('胜率口径：%s = 跟风收益 %s 0 的记录占比（胜 = 跟风收益>0，即 T+1 开盘买入、T+2 收盘卖出，基于 prices 日K前复权）；'
                 'pending（K线不足2根：停牌/新上市/价格未回填）不计入%s'
                 % (side_name + '胜率', '>' if side == 'buy' else '<',
                    '；开盘≈涨停（一字）记录买入侧不计入' if blk else ''))
    text = '\n'.join(lines) + '\n'

    if not os.path.isdir(out_dir):
        os.makedirs(out_dir)
    path = os.path.join(out_dir, '%s.txt' % anchor)
    with open(path, 'w', encoding='utf-8') as f:
        f.write(text)
    return path, text


def main():
    ap = argparse.ArgumentParser(
        description='生成当日席位快照 reports/<最新交易日>.txt（多窗口胜率矩阵 + 累计榜）')
    ap.add_argument('--side', choices=['buy', 'sell'], default='buy',
                    help='buy=买入榜(买额>0)，sell=卖出榜(卖额>0)，默认 buy')
    ap.add_argument('--min-count', type=min_count_type, default=20,
                    help='近30天窗口最小有效样本数，默认 20')
    ap.add_argument('--top', type=int, default=30, help='每榜显示前 N 名，默认 30')
    args = ap.parse_args()

    path, _text = generate(side=args.side, min_count=args.min_count, top=args.top)
    print('已生成快照: %s' % path)


if __name__ == '__main__':
    main()
