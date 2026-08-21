# -*- coding: utf-8 -*-
"""公共工具：数据库建表、东方财富 API 调用（重试+分页）、日期处理。"""
import datetime
import os
import sqlite3
import time

import requests

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'lhb.db')

API_URL = 'https://datacenter-web.eastmoney.com/api/data/v1/get'
PAGE_SIZE = 500
TIMEOUT = 20
RETRIES = 2          # 失败后的额外重试次数
RETRY_WAIT = 1.0     # 重试间隔秒

# reportName, sortColumns, sortTypes
REPORTS = {
    'stocks': ('RPT_DAILYBILLBOARD_DETAILSNEW', 'SECURITY_CODE', 1),
    'buy':    ('RPT_BILLBOARD_DAILYDETAILSBUY', 'BUY', -1),
    'sell':   ('RPT_BILLBOARD_DAILYDETAILSSELL', 'SELL', -1),
}

_DDL = [
    """CREATE TABLE IF NOT EXISTS stocks (
      trade_date TEXT, code TEXT, name TEXT,
      explanation TEXT, change_type TEXT,
      close_price REAL, change_rate REAL,
      buy_amt REAL, sell_amt REAL, net_amt REAL,
      d1 REAL, d2 REAL, d5 REAL, d10 REAL,
      PRIMARY KEY (trade_date, code, change_type)
    )""",
    """CREATE TABLE IF NOT EXISTS seats (
      trade_date TEXT, code TEXT, name TEXT,
      dept_code TEXT, dept_name TEXT,
      buy_amt REAL, sell_amt REAL, net_amt REAL,
      PRIMARY KEY (trade_date, code, dept_code)
    )""",
    # 席位详情按 dept_code 查询（webapp /api/seat、trend 单席位）走索引，
    # 否则每次全表扫描 20w+ 行
    """CREATE INDEX IF NOT EXISTS idx_seats_dept ON seats(dept_code)""",
    """CREATE TABLE IF NOT EXISTS prices (
      code TEXT, trade_date TEXT,
      open REAL, close REAL,
      PRIMARY KEY (code, trade_date)
    )""",
    """CREATE TABLE IF NOT EXISTS returns (
      trade_date TEXT, code TEXT, r REAL, blocked INTEGER, realized_on TEXT,
      PRIMARY KEY (trade_date, code)
    )""",   # 跟风收益物化表：r 可为 NULL（已知不足2根K，区别于尚未计算）；
             # blocked=1 表示 T+1 开盘≈涨停（一字/秒板），buy 侧统计剔除；
             # realized_on = r 的实现日（T 后第2根K日期，r NULL 时亦 NULL），
             # 回看统计用 realized_on<=anchor 过滤防未来数据
]


def apply_ddl(conn):
    """按 _DDL 建表（IF NOT EXISTS，幂等）。connect 与旧表迁移重建共用。"""
    for ddl in _DDL:
        conn.execute(ddl)
    conn.commit()


def connect(path=None, readonly=False):
    """打开数据库连接。readonly=True 时以 file:...?mode=ro URI 只读打开并跳过
    建表 DDL（无法也无需写库），文件不存在时报清晰错误（webapp 等只读场景用）。"""
    db_path = path or DB_PATH
    # timeout=30：避免与回填进程并发写库时偶发 database is locked
    if readonly:
        if not os.path.isfile(db_path):
            raise FileNotFoundError(
                '数据库文件不存在: %s（只读模式要求库已存在，请先 fetch 或 sync pull）'
                % db_path)
        return sqlite3.connect('file:%s?mode=ro' % db_path, timeout=30, uri=True)
    conn = sqlite3.connect(db_path, timeout=30)
    apply_ddl(conn)
    return conn


def _api_get(report_name, trade_date, sort_columns, sort_types,
             page_number=1, page_size=PAGE_SIZE):
    """单页请求，带重试。无数据（非交易日/未发布）返回 []，其余失败抛异常。"""
    params = {
        'sortColumns': sort_columns,
        'sortTypes': sort_types,
        'pageSize': page_size,
        'pageNumber': page_number,
        'reportName': report_name,
        'columns': 'ALL',
        'source': 'WEB',
        'client': 'WEB',
        'filter': "(TRADE_DATE='%s')" % trade_date,
    }
    last_err = None
    for attempt in range(RETRIES + 1):
        try:
            r = requests.get(API_URL, params=params, timeout=TIMEOUT)
            r.raise_for_status()
            js = r.json()
            if js.get('result') and js['result'].get('data'):
                return js['result']['data']
            # 只有「明确无数据」才当空返回：东财约定 code=9201（success=false、
            # "返回数据为空"，非交易日/未发布即此形态），或 data 为空列表且无
            # 错误 message；其余 result:null 属接口故障，抛异常走重试，避免漏数据
            if js.get('code') == 9201:
                return []
            if (isinstance(js.get('result'), dict)
                    and js['result'].get('data') == [] and not js.get('message')):
                return []
            raise RuntimeError('API返回异常: %s' % js.get('message'))
        except Exception as e:
            last_err = e
            if attempt < RETRIES:
                time.sleep(RETRY_WAIT)
    raise RuntimeError('接口 %s 请求失败（%s）: %s' % (report_name, trade_date, last_err))


def fetch_report(key, trade_date):
    """抓取某日某报表全部分页数据，返回 list。"""
    report_name, sort_columns, sort_types = REPORTS[key]
    rows = []
    page = 1
    while True:
        data = _api_get(report_name, trade_date, sort_columns, sort_types, page)
        if not data:
            break
        rows.extend(data)
        if len(data) < PAGE_SIZE:
            break
        page += 1
    return rows


def has_data(trade_date):
    """轻量探测某日榜单是否有数据（用于自动定位最近交易日）。"""
    name, sc, st = REPORTS['stocks']
    return bool(_api_get(name, trade_date, sc, st, page_number=1, page_size=1))


def fmt_date(d):
    return d.strftime('%Y-%m-%d')


def parse_date(s):
    return datetime.datetime.strptime(s, '%Y-%m-%d').date()
