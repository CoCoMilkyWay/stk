# 研究面板: 日线 / 状态 / 股本 → 稠密 [日 × 股] numpy, 缓存 cache/panel.npz
import os, numpy as np, polars as pl
from common import CACHE, FUND
OUT = f'{CACHE}/panel.npz'

def months():
    return sorted(d for d in os.listdir(FUND) if len(d) == 7 and d[4] == '-')

def load(table, cols):
    fs = [f'{FUND}/{m}/{table}.parquet' for m in months() if os.path.exists(f'{FUND}/{m}/{table}.parquet')]
    return pl.concat([pl.read_parquet(f, columns=cols) for f in fs], how='vertical_relaxed')

def build():
    bar = load('cn_stock_real_bar1d', ['date','instrument','adjust_factor','pre_close','open','close','high','low','volume','amount','turn','upper_limit','lower_limit'])
    bar = bar.filter(~pl.col('instrument').str.ends_with('.BJ'))
    st = load('cn_stock_status', ['date','instrument','st_status','is_risk_warning','suspended','price_limit_status'])
    sh = load('cn_stock_shares', ['date','instrument','total_shares','a_float_shares'])
    dates = np.array(sorted(bar['date'].unique().to_list()), dtype='datetime64[D]')
    codes = np.array(sorted(bar['instrument'].unique().to_list()))
    D, N = len(dates), len(codes)
    di = {d: i for i, d in enumerate(dates)}
    ci = {c: i for i, c in enumerate(codes)}
    out = {'dates': dates, 'codes': codes}
    def put(df, cols, fill=np.nan, dt=np.float32):
        df = df.with_columns(pl.col('date').cast(pl.Date))
        r = np.array([di.get(np.datetime64(d, 'D'), -1) for d in df['date'].to_list()])
        c = np.array([ci.get(x, -1) for x in df['instrument'].to_list()])
        ok = (r >= 0) & (c >= 0)
        for col in cols:
            a = np.full((D, N), fill, dtype=dt)
            a[r[ok], c[ok]] = df[col].to_numpy()[ok].astype(dt)
            out[col] = a
    put(bar, ['adjust_factor','pre_close','open','close','high','low','amount','turn','upper_limit','lower_limit'])
    put(st, ['st_status','is_risk_warning','suspended','price_limit_status'], fill=-1, dt=np.int8)
    put(sh, ['total_shares','a_float_shares'])
    np.savez(OUT, **out)
    print('panel', D, N)

if __name__ == '__main__':
    build()
