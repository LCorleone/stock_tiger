# -*- coding: utf-8 -*-
"""营业部（席位）胜率统计。

用法:
  python3 report.py                          # 默认有效样本>=20、前30
  python3 report.py --min-count 3 --days 30 --top 20

统计与渲染拆分为可 import 的函数（daily.py / trend.py 复用）：
  get_d1_map / build_stats / build_stats_multi / rank_rows / render_rows / fmt_amt
"""
import argparse
import sqlite3
import sys
import unicodedata
from datetime import timedelta

from common import apply_ddl, connect, fmt_date, parse_date

# 净买入门槛：席位当日买入额 - 卖出额需大于该值才计入统计（元）。
# 买入榜/卖出榜报表的行都带双边金额，只上卖出榜的席位常附带零星买入额，
# 以「净买入超 100 万」近似还原有分量的买入榜席位。
NET_BUY_MIN = 1000000.0

NAME_W = 42   # 席位名称列显示宽度（CJK 算 2）


def _w(s):
    """字符串终端显示宽度（CJK 全角算 2）。"""
    return sum(2 if unicodedata.east_asian_width(c) in ('W', 'F') else 1 for c in s)


def _pad(s, width):
    """右侧补空格到指定显示宽度；超宽则截断加 …。"""
    if _w(s) > width:
        out = ''
        for c in s:
            if _w(out + c) + 1 > width:   # 留 1 格给 …
                break
            out += c
        s = out + '…'
    return s + ' ' * (width - _w(s))


def fmt_amt(v):
    if v is None:
        return '-'
    if abs(v) >= 1e8:
        return '%.2f亿' % (v / 1e8)
    if abs(v) >= 1e4:
        return '%.0f万' % (v / 1e4)
    return '%.0f' % v


def get_d1_map(conn):
    """(trade_date, code) -> d1。旧口径（T+1收盘涨幅），保留供对照。每股每日取一条（多个上榜原因时 d1 相同，MAX 兜底）。"""
    d1_map = {}
    for row in conn.execute(
            'SELECT trade_date, code, MAX(d1) AS d1 FROM stocks '
            'WHERE d1 IS NOT NULL GROUP BY trade_date, code'):
        d1_map[(row['trade_date'], row['code'])] = row['d1']
    return d1_map


# 物化跟风收益的 INSERT：内层按 (T,code) 聚合 stocks（同键多行仅取值相同的
# name/close_price，MAX 兼容），相关子查询定位 T 后第1根K（日期记为 d1）的
# 开盘 o1 与其后第2根K的收盘 c2；外层算 r = c2/o1 - 1 与 blocked。
# 曾测过 JOIN+ORDER BY+LIMIT 的写法，在 sqlite 3.27.2 上相关引用绑定错误
# （仅表内最早日期有值），故用本写法（已逐位对齐旧逻辑）。
# blocked（T+1 开盘≈涨停，一字/秒板，跟风买不到）：
#   涨幅 o1/cp - 1 >= 板块涨停阈值 - 容差 eps；阈值：30/68 开头 20%、
#   92/43/83/87/88 开头（北交所）30%、名称含 ST 5%、其余 10%（板块优先于 ST）；
#   eps = 0.003 + 0.012/cp（0.3% + 1.2分钱/cp，低价股 1 分钱舍入放大；
#   cp<=0 时 eps=0.003，且涨幅无法计算 → blocked=0）。
#   注：任务原文与 eps 分子 1.2 按字面是元，会使 cp<12.4元 的股全部 blocked
#   （主板 ~49%），与其自身验收例（+5% 主板股 blocked=0）矛盾，故按
#   「1 分钱舍入」语义取 1.2 分钱 = 0.012 元；若需字面口径改回 1.2 即可。
# realized_on（r 的实现日）= d2（T 后第 2 根K的日期，即 T+2 收盘卖出落地
#   的交易日）：回看统计（截至某 anchor 日）中 r 仅在 realized_on <= anchor
#   时才可用，否则属未来数据；r 为 NULL（不足 2 根K / 超 15 日缺口）时
#   realized_on 亦置 NULL，与 r 的可用性严格同步。
# r 防数据缺口：内层 d1 = T 后第 1 根K的日期；d1 距 T 超过 15 个日历日则 r
# 置 NULL（同 pending 不计入胜率）。短停牌（两周内）复牌那根K仍是"能买到
# 的第一个开盘"，照常计算；超过 15 天则无法区分「长期停牌」与「K线源截断
# 导致的历史缺失」——后者会把 r 算到几十天后的错误 K 上，宁缺勿错，
# 连同长期停牌一并置 NULL。
_RETURNS_SQL = """
INSERT OR REPLACE INTO returns
SELECT k.trade_date, k.code,
  CASE WHEN julianday(k.d1) - julianday(k.trade_date) > 15
       THEN NULL ELSE k.c2 / k.o1 - 1.0 END AS r,
  CASE
    WHEN k.o1 IS NULL OR k.cp IS NULL OR k.cp <= 0 THEN 0
    WHEN k.o1 / k.cp - 1.0 >= (
           CASE WHEN k.code LIKE '30%' OR k.code LIKE '68%' THEN 0.20
                WHEN k.code LIKE '92%' OR k.code LIKE '43%' OR k.code LIKE '83%'
                  OR k.code LIKE '87%' OR k.code LIKE '88%' THEN 0.30
                WHEN k.name LIKE '%ST%' THEN 0.05
                ELSE 0.10 END
           - 0.003 - 0.012 / k.cp)
    THEN 1 ELSE 0 END AS blocked,
  CASE WHEN k.o1 IS NULL OR k.c2 IS NULL
       OR julianday(k.d1) - julianday(k.trade_date) > 15
       THEN NULL ELSE k.d2 END AS realized_on
FROM (
  SELECT s.trade_date, s.code, MAX(s.name) AS name, MAX(s.close_price) AS cp,
    (SELECT MIN(trade_date) FROM prices
       WHERE code = s.code AND trade_date > s.trade_date) AS d1,
    (SELECT p1.open FROM prices p1
       WHERE p1.code = s.code AND p1.trade_date = (
         SELECT MIN(trade_date) FROM prices
         WHERE code = s.code AND trade_date > s.trade_date)) AS o1,
    (SELECT MIN(trade_date) FROM prices
       WHERE code = s.code AND trade_date > (
         SELECT MIN(trade_date) FROM prices
         WHERE code = s.code AND trade_date > s.trade_date)) AS d2,
    (SELECT p2.close FROM prices p2
       WHERE p2.code = s.code AND p2.trade_date = (
         SELECT MIN(trade_date) FROM prices
         WHERE code = s.code AND trade_date > (
           SELECT MIN(trade_date) FROM prices
           WHERE code = s.code AND trade_date > s.trade_date))) AS c2
  FROM stocks s
  GROUP BY s.trade_date, s.code
) k
"""


def _ensure_returns_schema(conn):
    """旧库迁移：returns 表缺 blocked / realized_on 列（旧版建表）时 DROP 后按新 DDL 重建。

    returns 为缓存物化表，删了会全量重建，数据无损；在 rebuild_returns /
    get_returns / get_returns_with_realized / get_blocked 入口检测，首次调用
    自动完成迁移。"""
    cols = [row[1] for row in conn.execute('PRAGMA table_info(returns)')]
    if 'blocked' in cols and 'realized_on' in cols:
        return
    with conn:
        conn.execute('DROP TABLE IF EXISTS returns')
    apply_ddl(conn)
    rebuild_returns(conn)


def rebuild_returns(conn, only_dates=None):
    """重建物化表 returns（跟风收益 r + 一字标记 blocked + 实现日 realized_on），
    事务内先删后插，幂等可重跑。

    only_dates=None 全量重建；为日期列表时只重建这些 trade_date（增量，供
    fetch.py 日K线回填后刷新近期榜单日）。INSERT OR REPLACE 按主键整行覆盖，
    新增 realized_on 列对增量/全量路径同样生效。计算纯 SQL 走 prices PK 索引，
    全量约 0.5s。r 为 NULL（不足 2 根K）也落库，与「尚未计算」区分。"""
    _ensure_returns_schema(conn)
    with conn:
        if only_dates:
            ph = ','.join('?' * len(only_dates))
            dates = list(only_dates)
            conn.execute('DELETE FROM returns WHERE trade_date IN (%s)' % ph, dates)
            conn.execute(_RETURNS_SQL.rstrip().rstrip(';')
                         + ' WHERE k.trade_date IN (%s)' % ph, dates)
        else:
            conn.execute('DELETE FROM returns')
            conn.execute(_RETURNS_SQL)


def _returns_ready(conn):
    """returns 物化表存在且非空（只读路径判断用，不触发建表/重建）。"""
    if conn.execute("SELECT 1 FROM sqlite_master "
                    "WHERE type='table' AND name='returns'").fetchone() is None:
        return False
    return conn.execute('SELECT COUNT(*) FROM returns').fetchone()[0] > 0


def get_returns(conn, allow_rebuild=True):
    """(trade_date, code) -> 跟风收益 r（小数）或 None（pending）。

    r = 该股 T 之后第 2 根日K收盘 / 第 1 根日K开盘 - 1，即跟风者 T+1 开盘买入、
    T+2 收盘卖出的收益；用该股自身K线序列（prices 表，前复权），停牌时第 1 根
    =复牌那根（近似可接受）。K线不足 2 根 → None（pending：停牌/新上市/价格未回填）。
    结果由 rebuild_returns 物化在 returns 表（纯 SQL 计算）；表为空或为无
    blocked 列的旧结构时在此自动重建后重读（首次运行自动迁移，保证向后兼容）。
    allow_rebuild=False（webapp 只读连接用）：表为空/缺表时直接返回空映射，
    不触发 rebuild/DROP（只读连接也写不进），调用方按空数据展示。
    blocked 记录（一字）的 r 值照常返回（供展示用），统计聚合
    请另行配合 get_blocked 剔除。"""
    if allow_rebuild:
        _ensure_returns_schema(conn)
        if conn.execute('SELECT COUNT(*) FROM returns').fetchone()[0] == 0:
            rebuild_returns(conn)
    elif not _returns_ready(conn):
        return {}
    returns = {}
    for td, code, r in conn.execute('SELECT trade_date, code, r FROM returns'):
        returns[(td, code)] = r
    return returns


def get_returns_with_realized(conn, allow_rebuild=True):
    """(trade_date, code) -> (r, realized_on)。

    realized_on = 该笔 r 的实现日（T 后第 2 根日K的日期，即 T+1 开盘买入、
    T+2 收盘卖出落地的交易日）；r 为 NULL（不足 2 根K / 超 15 日缺口）时
    realized_on 亦为 NULL。回看统计（截至某 anchor 日）用它比较：
    realized_on <= anchor 的 r 才是当时已知结果，> anchor 的属未来数据
    （webapp.py 的 _r_map_asof 视图做此过滤）。allow_rebuild 语义同
    get_returns（webapp 只读连接传 False，表空/缺表时返回空映射）。"""
    if allow_rebuild:
        _ensure_returns_schema(conn)
        if conn.execute('SELECT COUNT(*) FROM returns').fetchone()[0] == 0:
            rebuild_returns(conn)
    elif not _returns_ready(conn):
        return {}
    returns = {}
    for td, code, r, realized_on in conn.execute(
            'SELECT trade_date, code, r, realized_on FROM returns'):
        returns[(td, code)] = (r, realized_on)
    return returns


def get_blocked(conn):
    """返回 {(trade_date, code)}：T+1 开盘≈涨停（一字/秒板，跟风买不到）集合。

    用于统计聚合剔除（一字买入不可成交）。单次 SELECT + set 查找 O(1)，
    性能开销可忽略。"""
    _ensure_returns_schema(conn)
    return set((td, code) for td, code in conn.execute(
        'SELECT trade_date, code FROM returns WHERE blocked = 1'))


def build_stats_multi(conn, cutoffs, end=None, r_map=None, blocked=None):
    """一次扫描同时计算多个下界窗口的按席位统计（daily.py 多窗口矩阵复用）。

    只统计买入侧（净买入 buy_amt-sell_amt > 100万 的记录）。胜负与均值均基于跟风收益 r（get_returns）：
    胜 = r>0；r 为 None（K线不足2根：停牌/新上市/价格未回填）计为 pending，
    不计入胜率；blocked（T+1 开盘≈涨停，一字买不到）单独计数、不进分母。
    cutoffs: 下界日期列表，元素为 'YYYY-MM-DD' 或 None（不限下界）。
    r_map: 可复用的 get_returns 结果（webapp.py 跨请求缓存用），None 时现场计算。
    blocked: 可复用的 get_blocked 结果（剔除用），None 时现场计算。
    返回 dict: cutoff -> (agg, 总记录数, pending数, blocked数)，与 build_stats
    单次返回值同构。SQL 只按各窗口中最小的下界过滤，行级再按各 cutoff 分桶累加。"""
    if r_map is None:
        r_map = get_returns(conn)
    if blocked is None:
        blocked = get_blocked(conn)
    cutoffs = list(cutoffs)
    sql = ('SELECT trade_date, code, dept_code, dept_name, buy_amt, sell_amt FROM seats')
    conds, params = [], []
    # None 表示不限下界，此时 SQL 不能加下界（否则全历史窗口会被截断）
    lower = None if None in cutoffs else min(cutoffs)
    if lower:
        conds.append('trade_date >= ?')
        params.append(lower)
    if end:
        conds.append('trade_date <= ?')
        params.append(end)
    if conds:
        sql += ' WHERE ' + ' AND '.join(conds)

    def _blank(row):
        return {'code': row['dept_code'], 'name': row['dept_name'],
                'count': 0, 'valid': 0, 'wins': 0, 'r_sum': 0.0, 'amt': 0.0}

    aggs = {c: {} for c in cutoffs}
    totals = dict.fromkeys(cutoffs, 0)
    pendings = dict.fromkeys(cutoffs, 0)
    blockeds = dict.fromkeys(cutoffs, 0)
    for row in conn.execute(sql, params):
        amt = row['buy_amt']
        # 只计净买入超门槛（见模块顶部 NET_BUY_MIN 注释）
        if (amt or 0) - (row['sell_amt'] or 0) <= NET_BUY_MIN:
            continue
        r = r_map.get((row['trade_date'], row['code']))
        for c in cutoffs:
            if c and row['trade_date'] < c:
                continue
            a = aggs[c].setdefault(row['dept_code'], _blank(row))
            totals[c] += 1
            a['count'] += 1
            a['amt'] += amt
            if r is None:
                pendings[c] += 1
            elif (row['trade_date'], row['code']) in blocked:
                blockeds[c] += 1
            else:
                a['valid'] += 1
                a['r_sum'] += r
                if r > 0:
                    a['wins'] += 1
    return {c: (aggs[c], totals[c], pendings[c], blockeds[c]) for c in cutoffs}


def build_stats(conn, cutoff=None, end=None):
    """按席位聚合统计（买入侧）。返回 (agg, 总记录数, pending数, blocked数)。

    agg: dept_code -> {code, name, count, valid, wins, r_sum, amt}，胜负/均值
    基于跟风收益 r（T+1开盘买入、T+2收盘卖出；胜 = r>0）。
    blocked（一字）与 pending 均不进分母。cutoff/end 为
    trade_date 下/上界（含端点），None 表示不限。只计净买入（buy_amt-sell_amt > 100万）的记录。"""
    return build_stats_multi(conn, [cutoff], end)[cutoff]


def min_count_type(s):
    """argparse type：--min-count 需为 >=1 的整数（0 会让 valid=0 的席位入榜，
    胜率除零），供 report/daily/trend 三个入口共用。"""
    try:
        v = int(s)
    except ValueError:
        raise argparse.ArgumentTypeError('需为整数: %r' % s)
    if v < 1:
        raise argparse.ArgumentTypeError('最小有效样本数需 >= 1（0 会导致胜率除零）')
    return v


def rank_rows(agg, min_count, top):
    """按胜率降序（同胜率按有效样本降序）取前 top。"""
    rows = [a for a in agg.values() if a['valid'] >= min_count]
    # valid=0 防除零（min_count=0 经函数直调时可能出现，CLI 入口已拦 >=1）
    rows.sort(key=lambda a: (a['wins'] / a['valid'] if a['valid'] else 0,
                             a['valid']), reverse=True)
    return rows[:top]


def render_rows(rows, amt_col=None):
    """渲染榜单表格，返回行列表（首行为表头）。"""
    if amt_col is None:
        amt_col = '累计买入'
    header = (_pad('#', 4) + _pad('营业部/席位', NAME_W) + '  ' + _pad('次数', 6)
              + _pad('有效', 6) + _pad('胜', 5) + _pad('胜率%', 8)
              + _pad('平均跟风%', 10) + amt_col)
    lines = [header, '-' * _w(header)]
    for i, a in enumerate(rows, 1):
        rate = a['wins'] / a['valid'] * 100
        avg_r = a['r_sum'] / a['valid'] * 100
        lines.append(_pad(str(i), 4) + _pad(a['name'], NAME_W) + '  '
                     + _pad(str(a['count']), 6) + _pad(str(a['valid']), 6)
                     + _pad(str(a['wins']), 5) + _pad('%.1f' % rate, 8)
                     + _pad('%+.2f' % avg_r, 10) + fmt_amt(a['amt']))
    return lines


def n_qualified(agg, min_count):
    """有效样本 >= min_count 的席位数（不受 top 截断影响）。"""
    return len([a for a in agg.values() if a['valid'] >= min_count])


def main():
    ap = argparse.ArgumentParser(description='龙虎榜席位胜率统计')
    ap.add_argument('--min-count', type=min_count_type, default=20,
                    help='最小有效样本数，默认 20')
    ap.add_argument('--days', type=int, default=0,
                    help='只看最近 N 个自然日（以库内最新交易日为锚），0=全部')
    ap.add_argument('--top', type=int, default=30, help='显示前 N 名，默认 30')
    args = ap.parse_args()

    conn = connect()
    conn.row_factory = sqlite3.Row
    try:
        latest = conn.execute('SELECT MAX(trade_date) FROM seats').fetchone()[0]
        if latest is None:
            sys.exit('库中无席位数据，请先运行 fetch.py / backfill.py')

        cutoff = None
        if args.days > 0:
            cutoff = fmt_date(parse_date(latest) - timedelta(days=args.days))

        agg, total, pending, blocked_n = build_stats(conn, cutoff)
    finally:
        conn.close()

    rows = rank_rows(agg, args.min_count, args.top)

    lines = render_rows(rows)
    for line in lines:
        print(line)
    print('-' * _w(lines[0]))
    blk_part = '，开盘≈涨停(买不到) %d 条（T+1开盘即≈涨停，跟风买不到，未计入买入胜率）' % blocked_n
    print('统计区间: %s ~ %s%s ｜ 买入榜共 %d 条席位记录，pending %d 条（K线不足2根：停牌/新上市/价格未回填，未计入胜率）%s'
          % (cutoff or '最早', latest,
             '（最近%d自然日）' % args.days if cutoff else '',
             total, pending, blk_part))
    print('胜率口径：买入胜率 = 跟风收益 > 0 的记录占比（跟风收益：T+1开盘买入、T+2收盘卖出，基于 prices 日K前复权）；开盘≈涨停（一字）记录不计入')
    print('有效样本>=%d 的席位共 %d 个，显示前 %d 个'
          % (args.min_count, n_qualified(agg, args.min_count), args.top))


if __name__ == '__main__':
    main()
