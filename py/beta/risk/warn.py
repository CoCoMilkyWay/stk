# 系统已有的预警过滤 flt_warn 的近似 (features/engine/fund/State.hpp): profit_st / revenue_st / trading_st (dividend_st 未做)
import numpy as np, polars as pl, core, structured, os, facs
from common import CACHE
OUT = f'{CACHE}/warn.npz'
def build():
    if os.path.exists(OUT):
        z = np.load(OUT); return z['warn'], z['profit'], z['revenue'], z['trading']
    D, N = core.D, core.N
    f = structured.load('forecast', ['ts_code', 'ann_date', 'end_date', 'type', 'last_parent_net'])
    f = structured.with_ib(f).filter(pl.col('type').is_in(['首亏', '续亏']) & (pl.col('end_date').str.slice(4, 4) == '1231'))
    f = f.with_columns(pl.col('end_date').str.slice(0, 4).cast(pl.Int32).alias('ey'))
    # 终止: 次年 4/30 (正式年报可见行更早则取它: 用 fund ttm 报告期 = 该年 1231 首次可见)
    FD = np.load(f'{CACHE}/fund.npz'); rdate = FD['ttm_report_date']
    profit = np.zeros((D, N), bool); revenue = np.zeros((D, N), bool)
    rev = FD['ttm_total_operating_revenue_ttm']
    main = core.board == 0
    for i, b, ey, lpn, ad in zip(f['i'].to_list(), f['b'].to_list(), f['ey'].to_list(), f['last_parent_net'].to_list(), f['d'].to_list()):
        lo = b + 1
        hi = int(np.searchsorted(core.dates, np.datetime64(f'{ey + 1}-04-30'), 'right'))
        rep = np.where(rdate[lo:hi, i] >= ey * 10000 + 1231)[0]
        if len(rep): hi = lo + rep[0]
        if lo >= hi: continue
        if lpn is not None and lpn < 0:
            profit[lo:hi, i] = True
        if main[i] and ey >= 2021:
            thr = 3e8 if ey >= 2024 else 1e8
            revenue[lo:hi, i] |= rev[lo:hi, i] < thr
    c = core.ffill(np.where(core.traded, core.close, np.nan))
    thr = np.where(main, 5e8, 3e8)[None, :]
    low = (c < 1) | (core.mcap < thr)
    run = np.zeros(N, int); trading = np.zeros((D, N), bool)
    for r in range(D):
        run = np.where(low[r], run + 1, 0); trading[r] = run >= 15
    warn = profit | revenue | trading
    np.savez_compressed(OUT, warn=warn, profit=profit, revenue=revenue, trading=trading)
    return warn, profit, revenue, trading
if __name__ == '__main__':
    w, p, r, t = build()
    print(w.mean(), p.mean(), r.mean(), t.mean())
