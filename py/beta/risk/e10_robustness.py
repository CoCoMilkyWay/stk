# 价量 / 流动性状态 + 主因子参数稳健性 (真池 100 / 400 + 全市场)
import numpy as np, polars as pl, core, facs, statefx as s, warnings, cands
from common import CACHE
warnings.filterwarnings('ignore')
D, N = core.D, core.N
ac = core.ac
def ret(k):
    r = np.full((D, N), np.nan); r[k:] = ac[k:] / ac[:-k] - 1; return r
def csum(M):
    return np.vstack([np.zeros((1, N)), np.cumsum(M, 0)])
def cnt(M, k):
    c = csum(M); return c[np.arange(D) + 1] - c[np.maximum(np.arange(D) + 1 - k, 0)]
amt = np.where(core.traded, core.amount, np.nan)
def rmean(x, k):
    v = np.nan_to_num(x); m = np.isfinite(x)
    a = cnt(v, k); n = cnt(m, k)
    with np.errstate(invalid='ignore', divide='ignore'):
        return a / n
F = {}
for k, th in [(10, -0.2), (20, -0.25), (20, -0.3), (20, -0.4), (60, -0.4), (60, -0.5)]:
    F[f'{k}日跌>{-int(th*100)}%'] = ret(k) < th
for k, th in [(20, 0.4), (20, 0.6), (60, 1.0), (60, 1.5)]:
    F[f'{k}日涨>{int(th*100)}%'] = ret(k) > th
ld = core.limdn; lu = core.traded & (core.close >= core.ul - 1e-4)
for k, n in [(3, 1), (5, 1), (10, 1), (20, 1), (20, 2), (60, 3)]:
    F[f'近{k}日跌停≥{n}'] = cnt(ld, k) >= n
for k, n in [(5, 3), (10, 3), (10, 4), (20, 6)]:
    F[f'近{k}日涨停≥{n}'] = cnt(lu, k) >= n
a20 = rmean(amt, 20); a60 = rmean(amt, 60)
F['日均额<1000万'] = a20 < 1e7
F['日均额<500万'] = a20 < 5e6
F['额放大>3倍'] = rmean(amt, 5) / a60 > 3
F['额萎缩<0.3'] = rmean(amt, 5) / a60 < 0.3
vol = core.vol60
for q in (0.9, 0.95):
    th = np.nanquantile(np.where(s.base_elig, vol, np.nan), q, axis=1, keepdims=True)
    F[f'60日波动>{int(q*100)}分位'] = vol > th
c = core.ffill(np.where(core.traded, core.close, np.nan))
for p in (1.5, 2.0, 2.5, 3.0):
    F[f'股价<{p}元'] = c < p
for m in (5e8, 6e8, 8e8, 10e8):
    F[f'市值<{m/1e8:.0f}亿'] = core.mcap < m
lo250 = np.full((D, N), np.nan)
F['创250日新低'] = False
mn = np.fmin.accumulate(ac[::-1], axis=0)[::-1]
et = pl.read_parquet(f'{CACHE}/ev_title.parquet')
for cnd in ['可能*ST', '无法按期披露', '失信被执行', '债务逾期', '审计非标', '立案', '股份司法拍卖']:
    for k in (20, 60, 120, 250, 500):
        F[f'{cnd}≤{k}d'] = facs.event_matrix(et.filter(pl.col('cond') == cnd), k)
del F['创250日新低']
U3 = ('all', 'real4', 'real')
rows = [s.row(k, v, U3) for k, v in F.items()]
pl.DataFrame(rows).write_parquet(f'{CACHE}/exp10.parquet')
