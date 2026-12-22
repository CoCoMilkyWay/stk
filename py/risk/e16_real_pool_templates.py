# 真池 400 内: 标题模板的事件后 20 日超额 (中位, 相对中位基准) 内外一致为负的
import polars as pl, numpy as np, statefx as s, warnings
from common import CACHE
warnings.filterwarnings('ignore')
r = pl.read_parquet(f'{CACHE}/r_tmpl.parquet')
U = s.universe('real4')
r = r.with_columns(pl.Series('real4', U[r['b'].to_numpy(), r['i'].to_numpy()]))
x = r.filter(pl.col('real4'))
t = x.group_by('cond').agg(pl.len().alias('n'), pl.col('i').n_unique().alias('stk'), pl.col('g20').median().alias('d20'), pl.col('g60').median().alias('d60'),
                           pl.col('crash').mean().alias('cr'),
                           pl.col('g20').filter(pl.col('y') < 2021).median().alias('d20_in'), pl.col('g20').filter(pl.col('y') >= 2021).median().alias('d20_out'),
                           (pl.col('y') < 2021).sum().alias('n_in'), (pl.col('y') >= 2021).sum().alias('n_out'))
t = t.filter((pl.col('stk') >= 12) & (pl.col('n_in') >= 5) & (pl.col('n_out') >= 5) & (pl.col('d20_in') < -0.015) & (pl.col('d20_out') < -0.015)).sort('d20')
with pl.Config(tbl_rows=80, tbl_width_chars=250, fmt_str_lengths=60, float_precision=3, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    print(t)
