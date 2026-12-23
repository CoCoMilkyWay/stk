# 单因子剔除 (晚一日): 小盘池 (已剔系统预警) 年化 / 回撤 / 被剔行占比 的变化, 内外两段
import numpy as np, polars as pl, cands_ext, statefx as s, warnings
from common import CACHE
warnings.filterwarnings('ignore')
F = cands_ext.build()
base = s.fast_bt()
U = s.universe('real')
rows = []
for k, M in F.items():
    r = s.fast_bt(M)
    rows.append(dict(factor=k, 剔行=float((M & U)[s.START_ROW:].sum() / U[s.START_ROW:].sum()),
                     Δ全=r['全']['ann'] - base['全']['ann'], Δ内=r['内']['ann'] - base['内']['ann'], Δ外=r['外']['ann'] - base['外']['ann'],
                     Δmdd=r['全']['mdd'] - base['全']['mdd'], Δ暴跌率=r['全']['crash'] - base['全']['crash']))
df = pl.DataFrame(rows).sort('Δ全', descending=True)
df.write_parquet(f'{CACHE}/exp13.parquet')
with pl.Config(tbl_rows=200, tbl_width_chars=200, fmt_str_lengths=28, float_precision=4, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    print(df)
