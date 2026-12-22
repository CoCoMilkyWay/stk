# 全部候选 × 宇宙 (全市场 / 真池400 / 真池100): 前瞻超额 + 暴跌提升 + 暴跌召回
import numpy as np, polars as pl, core, cands, statefx as s, warnings, sys
from common import CACHE
warnings.filterwarnings('ignore')
F = cands.build()
U3 = ('all', 'real4', 'real')
rows = []
crash = {}
for u in U3:
    U = s.universe(u)
    ss, ii = np.where(core.crash_start); ok = ss >= s.START_ROW + 1; ss, ii = ss[ok], ii[ok]
    m = U[ss - 1, ii]; crash[u] = (ss[m], ii[m])
for k, M in F.items():
    rec = s.row(k, M, U3)
    for u in U3:
        ss, ii = crash[u]; hit = M[ss - 1, ii]
        rec[f'{u}_recall'] = hit.mean(); rec[f'{u}_rec_out'] = hit[ss >= s.SPLIT_ROW].mean()
    rows.append(rec)
df = pl.DataFrame(rows)
df.write_parquet(f'{CACHE}/exp8.parquet')
print({u: len(crash[u][0]) for u in U3})
