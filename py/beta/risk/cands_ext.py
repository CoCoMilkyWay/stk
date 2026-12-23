# 扩展候选: cands + 新标题条件窗 + 价量 / 流动性
import numpy as np, polars as pl, core, facs, cands, os
from common import CACHE
OUT = f'{CACHE}/cands_ext.npz'
def build():
    if os.path.exists(OUT):
        z = np.load(OUT); return {k: z[k] for k in z.files}
    F = dict(cands.build())
    en = pl.read_parquet(f'{CACHE}/ev_new.parquet')
    for c, k in [('内控否定', 250), ('调查通知书', 60), ('司法执行', 60), ('延期披露定期报告', 60), ('股价异动问询', 60)]:
        F[f'{c}≤{k}d'] = facs.event_matrix(en.filter(pl.col('cond') == c), k)
    D, N = core.D, core.N
    def cnt(M, k):
        c = np.vstack([np.zeros((1, N)), np.cumsum(M, 0)]); return c[np.arange(D) + 1] - c[np.maximum(np.arange(D) + 1 - k, 0)]
    lu = core.traded & (core.close >= core.ul - 1e-4)
    F['近5日涨停≥3'] = cnt(lu, 5) >= 3
    r20 = np.full((D, N), np.nan); r20[20:] = core.ac[20:] / core.ac[:-20] - 1
    F['20日涨>40%'] = r20 > 0.4
    amt = np.where(core.traded, core.amount, 0.0); m = core.traded.astype(float)
    a5 = cnt(amt, 5) / np.maximum(cnt(m, 5), 1); a60 = cnt(amt, 60) / np.maximum(cnt(m, 60), 1); a20 = cnt(amt, 20) / np.maximum(cnt(m, 20), 1)
    F['额放大>3倍'] = a5 / np.where(a60 > 0, a60, np.nan) > 3
    F['日均额<500万'] = a20 < 5e6
    c = core.ffill(np.where(core.traded, core.close, np.nan))
    F['股价<2.5元'] = c < 2.5
    F['市值<6亿'] = core.mcap < 6e8
    th = np.nanquantile(np.where(core.traded, core.vol60, np.nan), 0.95, axis=1, keepdims=True)
    F['60日波动>95分位'] = core.vol60 > th
    np.savez_compressed(OUT, **F)
    return F
