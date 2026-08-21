# -*- coding: utf-8 -*-
"""抓取某日龙虎榜数据入库：上榜股票 + 买入/卖出席位明细。

用法:
  python3 fetch.py --date 2025-12-19   # 指定日期
  python3 fetch.py                     # 自动取最近 7 天内最近的有数据交易日
"""
import argparse
import datetime
import sys

from common import connect, fetch_report, fmt_date, has_data, parse_date


def _merge_seats(buy_rows, sell_rows):
    """合并买入/卖出席位报表，返回 {(code, dept_code): {stock_name, dept_name, buy, sell, net}}。
    同一(股票,席位)因多个上榜原因(TRADE_ID)重复出现，金额取 MAX 而非求和；
    net = buy - sell 重新计算。"""
    merged = {}
    for r in buy_rows + sell_rows:
        key = (r.get('SECURITY_CODE') or '', r.get('OPERATEDEPT_CODE') or '')
        buy = r.get('BUY') or 0.0
        sell = r.get('SELL') or 0.0
        cur = merged.get(key)
        if cur is None:
            cur = {
                'code': key[0],
                'dept_code': key[1],
                'stock_name': r.get('SECURITY_NAME_ABBR') or '',
                'dept_name': r.get('OPERATEDEPT_NAME') or '',
                'buy': buy,
                'sell': sell,
            }
            merged[key] = cur
        else:
            cur['buy'] = max(cur['buy'], buy)
            cur['sell'] = max(cur['sell'], sell)
            if not cur['stock_name']:
                cur['stock_name'] = r.get('SECURITY_NAME_ABBR') or ''
            if not cur['dept_name']:
                cur['dept_name'] = r.get('OPERATEDEPT_NAME') or ''
    for v in merged.values():
        v['net'] = v['buy'] - v['sell']
    return merged


def fetch_day(conn, trade_date):
    """抓取某日全部数据入库（事务内先 DELETE 再 INSERT，幂等可重跑）。
    返回 (上榜股票数-去重, 席位记录数)；无数据（非交易日）返回 None。"""
    stock_rows = fetch_report('stocks', trade_date)
    if not stock_rows:
        return None
    seats = _merge_seats(fetch_report('buy', trade_date),
                         fetch_report('sell', trade_date))

    stock_params = [(
        r.get('TRADE_DATE', '')[:10], r.get('SECURITY_CODE') or '',
        r.get('SECURITY_NAME_ABBR') or '', r.get('EXPLANATION') or '',
        r.get('CHANGE_TYPE') or '', r.get('CLOSE_PRICE'), r.get('CHANGE_RATE'),
        r.get('BILLBOARD_BUY_AMT'), r.get('BILLBOARD_SELL_AMT'),
        r.get('BILLBOARD_NET_AMT'), r.get('D1_CLOSE_ADJCHRATE'),
        r.get('D2_CLOSE_ADJCHRATE'), r.get('D5_CLOSE_ADJCHRATE'),
        r.get('D10_CLOSE_ADJCHRATE'),
    ) for r in stock_rows]
    seat_params = [(
        trade_date, v['code'], v['stock_name'], v['dept_code'], v['dept_name'],
        v['buy'], v['sell'], v['net'],
    ) for v in seats.values()]

    with conn:
        conn.execute('DELETE FROM stocks WHERE trade_date=?', (trade_date,))
        conn.execute('DELETE FROM seats WHERE trade_date=?', (trade_date,))
        conn.executemany(
            'INSERT OR REPLACE INTO stocks VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
            stock_params)
        conn.executemany(
            'INSERT OR REPLACE INTO seats VALUES (?,?,?,?,?,?,?,?)',
            seat_params)

    n_stocks = len({p[1] for p in stock_params})
    return n_stocks, len(seat_params)


def _refresh_pending(conn, before_date):
    """重抓近 10 天内 d1 仍为空的已有数据日，回填 T+1 涨幅。
当日抓取时 T+1 尚未发生，d1 为空；之后每天重抓即可补上。"""
    rows = conn.execute(
        "SELECT DISTINCT trade_date FROM stocks WHERE d1 IS NULL "
        "AND trade_date < ? AND trade_date >= date(?, '-10 day') "
        "ORDER BY trade_date", (before_date, before_date)).fetchall()
    for (d,) in rows:
        try:
            if fetch_day(conn, d) is not None:
                print('%s 重抓完成（回填 T+1 涨幅）' % d)
        except Exception as e:
            print('警告: 重抓 %s 失败: %s' % (d, e), file=sys.stderr)


def _refresh_returns(conn, trade_date):
    """增量重建近 10 天榜单日的跟风收益物化（returns 表）。

    日K回填只影响近期榜单日（T 后两根K可能延后到位，10 天窗口足够）；
    失败仅一行警告，不影响抓取。"""
    try:
        import report
        # 上界 <= trade_date：重抓历史日时只刷该日及之前 10 天窗口，
        # 避免把之后全部日期拿去重建
        dates = [r[0] for r in conn.execute(
            'SELECT DISTINCT trade_date FROM stocks '
            "WHERE trade_date >= date(?, '-10 day') AND trade_date <= ? "
            'ORDER BY 1', (trade_date, trade_date))]
        if dates:
            report.rebuild_returns(conn, only_dates=dates)
            print('跟风收益物化: 已更新近 %d 个日期' % len(dates))
    except Exception as e:
        print('警告: 跟风收益物化失败: %s' % e, file=sys.stderr)


def _ensure_prices_hook(conn, trade_date):
    """近 10 天上榜股的日K线入库（prices 表，供跟风收益计算），
    随后增量刷新同期 returns 物化表；失败仅一行警告，不影响抓取。"""
    try:
        import prices
        beg = conn.execute("SELECT date(?, '-10 day')",
                           (trade_date,)).fetchone()[0]
        # 上界 <= trade_date：重抓历史日时避免把该日之后全部 code 拿去补 prices
        codes = [r[0] for r in conn.execute(
            "SELECT DISTINCT code FROM stocks "
            "WHERE trade_date >= date(?, '-10 day') AND trade_date <= ?",
            (trade_date, trade_date))]
        if not codes:
            return
        ok, skipped, failed = prices.ensure_prices(conn, codes, beg)
        print('日K线回填: 成功 %d / 跳过 %d / 失败 %d' % (ok, skipped, failed))
    except Exception as e:
        print('警告: 日K线回填失败: %s' % e, file=sys.stderr)
    _refresh_returns(conn, trade_date)


def _gen_snapshot(trade_date):
    """入库成功后自动生成当日快照（调用 daily.generate）。
    快照失败只打一行警告，不影响抓取结果与退出码。"""
    try:
        import daily
        path, _ = daily.generate(anchor=trade_date)
        print('已生成当日快照: %s' % path)
    except Exception as e:
        print('警告: 当日快照生成失败: %s' % e, file=sys.stderr)


def main():
    ap = argparse.ArgumentParser(description='抓取龙虎榜数据入库')
    ap.add_argument('--date', help='交易日，格式 YYYY-MM-DD；缺省自动找最近交易日')
    args = ap.parse_args()

    if args.date:
        try:
            trade_date = fmt_date(parse_date(args.date))
        except ValueError:
            sys.exit('日期格式错误，应为 YYYY-MM-DD: %s' % args.date)
    else:
        trade_date = None
        today = datetime.date.today()
        for i in range(7):
            d = fmt_date(today - datetime.timedelta(days=i))
            try:
                if has_data(d):
                    trade_date = d
                    break
            except Exception as e:
                print('探测 %s 失败: %s' % (d, e), file=sys.stderr)
        if trade_date is None:
            sys.exit('最近 7 天内未找到有数据的交易日（或当日数据尚未发布）')

    conn = connect()
    try:
        result = fetch_day(conn, trade_date)
        if result is None:
            print('%s 无龙虎榜数据（非交易日或数据未发布）' % trade_date)
            return
        n_stocks, n_seats = result
        _refresh_pending(conn, trade_date)
        _ensure_prices_hook(conn, trade_date)
    finally:
        conn.close()

    print('%s 入库完成：上榜股票 %d 只（去重），席位记录 %d 条'
          % (trade_date, n_stocks, n_seats))
    _gen_snapshot(trade_date)


if __name__ == '__main__':
    main()
