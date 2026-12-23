# 暴跌召回: 各候选在起跌前一行 (s−1) 是否已亮; 宇宙 = 小盘400 / 全市场
import numpy as np, polars as pl, core, cands, statefx as s, warnings
from common import CACHE
warnings.filterwarnings('ignore')
F = cands.build()
rows = []
for uname in ['small4', 'all']:
    U = s.universe(uname)
    ss, ii = np.where(core.crash_start)
    ok = (ss >= s.START_ROW + 1)
    ss, ii = ss[ok], ii[ok]
    m = U[ss - 1, ii]; ss, ii = ss[m], ii[m]
    ins = ss < s.SPLIT_ROW
    urows = U[s.START_ROW:].sum()
    for k, M in F.items():
        hit = M[ss - 1, ii]
        rows.append(dict(u=uname, factor=k, crashes=len(ss), recall=hit.mean(), rec_in=hit[ins].mean(), rec_out=hit[~ins].mean(),
                         cost=(M[s.START_ROW:] & U[s.START_ROW:]).sum() / urows))
df = pl.DataFrame(rows).with_columns((pl.col('recall') / pl.col('cost')).alias('eff'))
with pl.Config(tbl_rows=200, tbl_width_chars=250, fmt_str_lengths=30, float_precision=3, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    for u in ['small4', 'all']:
        print(df.filter(pl.col('u') == u).sort('eff', descending=True))
df.write_parquet(f'{CACHE}/exp7.parquet')
