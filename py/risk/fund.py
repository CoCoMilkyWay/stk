# 基本面 PIT 面板: 可见行 = 发布日之后首个交易日 (偏保守); 前向填充到 [日 × 股], 缓存 cache/fund.npz
import os, numpy as np, polars as pl
from panel import FUND, months
import core
from common import CACHE
OUT = f'{CACHE}/fund.npz'

def scan(table, cols, filt=None):
    fs = [f'{FUND}/{m}/{table}.parquet' for m in months() if os.path.exists(f'{FUND}/{m}/{table}.parquet')]
    q = pl.concat([pl.scan_parquet(f).select(cols) for f in fs], how='vertical_relaxed')
    if filt is not None: q = q.filter(filt)
    return q.collect()

def to_panel(df, cols, key_date='date'):
    """df: date, instrument, report_date, cols...; 每股按 (可见行, report_date) 取最新报告期 → 前向填充"""
    df = df.with_columns(pl.col(key_date).cast(pl.Date), pl.col('report_date').cast(pl.Date))
    df = df.with_columns(pl.col('instrument').replace_strict(core.code_ix, default=-1).alias('i')).filter(pl.col('i') >= 0)
    vis = np.searchsorted(core.dates, df[key_date].to_numpy().astype('datetime64[D]'), 'right')
    df = df.with_columns(pl.Series('r', vis)).filter(pl.col('r') < core.D)
    # 同股: 只收报告期不倒退的行 (晚到的旧期不覆盖新期)
    df = df.sort(['i', 'r', 'report_date'])
    df = df.with_columns(pl.col('report_date').cum_max().over('i').alias('rmax')).filter(pl.col('report_date') >= pl.col('rmax'))
    df = df.unique(['i', 'r'], keep='last')
    out = {}
    r = df['r'].to_numpy(); i = df['i'].to_numpy()
    for c in cols + ['report_date']:
        a = np.full((core.D, core.N), np.nan, np.float32)
        v = df[c].to_numpy() if c != 'report_date' else df['report_date'].dt.year().to_numpy() * 10000 + df['report_date'].dt.month().to_numpy() * 100 + df['report_date'].dt.day().to_numpy()
        a[r, i] = v.astype(np.float32)
        out[c] = core.ffill(a)
    return out

def build():
    res = {}
    ttm_cols = ['total_operating_revenue_ttm', 'net_profit_to_parent_shareholders_ttm', 'total_profit_ttm', 'net_cffoa_ttm', 'operating_profit_ttm',
                'asset_impairment_loss_ttm', 'credit_impairment_loss_ttm']
    t = scan('cn_stock_financial_ttm_shift', ['date', 'instrument', 'report_date', 'shift'] + ttm_cols, pl.col('shift') == 0)
    p = to_panel(t, ttm_cols)
    for k, v in p.items(): res['ttm_' + k] = v
    # 年度 (报告期 12-31 的 TTM = 全年)
    fy = t.filter(pl.col('report_date').dt.month() == 12)
    p = to_panel(fy, ['total_operating_revenue_ttm', 'net_profit_to_parent_shareholders_ttm', 'total_profit_ttm'])
    for k, v in p.items(): res['fy_' + k] = v
    n = scan('cn_stock_financial_notes_shift', ['date', 'instrument', 'report_date', 'shift', 'nonrecurring_income_to_owner_ttm'], pl.col('shift') == 0)
    p = to_panel(n, ['nonrecurring_income_to_owner_ttm'])
    res['nonrec_ttm'] = p['nonrecurring_income_to_owner_ttm']
    nfy = n.filter(pl.col('report_date').dt.month() == 12)
    res['fy_nonrec'] = to_panel(nfy, ['nonrecurring_income_to_owner_ttm'])['nonrecurring_income_to_owner_ttm']
    bcols = ['total_equity_to_parent_shareholders', 'total_assets', 'total_liabilities', 'goodwill', 'other_receivables', 'accounts_receivable', 'inventories']
    b = scan('cn_stock_financial_balance_general_pit', ['date', 'instrument', 'report_date', 'change_type'] + bcols, pl.col('change_type') == 0)
    p = to_panel(b, bcols)
    for k, v in p.items(): res['bs_' + k] = v
    # 连续亏损年数 (年度归母净利 < 0 的连续年数, 截至最新年报)
    fyl = fy.select('date', 'instrument', 'report_date', 'net_profit_to_parent_shareholders_ttm').with_columns(pl.col('report_date').cast(pl.Date)).sort(['instrument', 'report_date', 'date'])
    fyl = fyl.unique(['instrument', 'report_date'], keep='first').sort(['instrument', 'report_date'])
    fyl = fyl.with_columns((pl.col('net_profit_to_parent_shareholders_ttm') < 0).cast(pl.Int32).alias('neg'))
    def streak(s):
        out, c = [], 0
        for x in s:
            c = c + 1 if x else 0; out.append(c)
        return out
    fyl = fyl.with_columns(pl.col('neg').map_batches(lambda s: pl.Series(streak(s.to_list())), return_dtype=pl.Int64).over('instrument').alias('loss_years'))
    res['loss_years'] = to_panel(fyl.with_columns(pl.col('loss_years').cast(pl.Float64)), ['loss_years'])['loss_years']
    np.savez(OUT, **res)
    print({k: float(np.isfinite(v[-1]).mean()) for k, v in res.items()})

if __name__ == '__main__':
    build()
