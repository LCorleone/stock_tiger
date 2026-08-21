# -*- coding: utf-8 -*-
"""区间回填：逐日调 fetch_day 入库，跳过无数据日（周末/节假日），单日失败不中断。

用法:
  python3 backfill.py --start 2025-11-01 --end 2025-12-19
"""
import argparse
import sys
import time
from datetime import timedelta

from common import connect, fmt_date, parse_date
from fetch import fetch_day


def main():
    ap = argparse.ArgumentParser(description='区间回填龙虎榜数据')
    ap.add_argument('--start', required=True, help='开始日期 YYYY-MM-DD')
    ap.add_argument('--end', required=True, help='结束日期 YYYY-MM-DD')
    args = ap.parse_args()

    try:
        d = parse_date(args.start)
        end = parse_date(args.end)
    except ValueError as e:
        sys.exit('日期格式错误（应为 YYYY-MM-DD）: %s' % e)
    if d > end:
        sys.exit('--start 不能晚于 --end')

    conn = connect()
    ok = skip = fail = 0
    try:
        while d <= end:
            ds = fmt_date(d)
            try:
                result = fetch_day(conn, ds)
                if result is None:
                    print('%s 跳过（无数据，非交易日/节假日）' % ds)
                    skip += 1
                else:
                    print('%s 入库：上榜 %d 只，席位 %d 条' % (ds, result[0], result[1]))
                    ok += 1
            except Exception as e:
                print('%s 失败：%s' % (ds, e))
                fail += 1
            d += timedelta(days=1)
            time.sleep(0.5)
    finally:
        conn.close()

    print('回填完成：成功 %d 天，跳过 %d 天，失败 %d 天' % (ok, skip, fail))


if __name__ == '__main__':
    main()
