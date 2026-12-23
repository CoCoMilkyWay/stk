import polars as pl, sys
from common import CACHE
df = pl.read_parquet(f'{CACHE}/exp8.parquet')
u = sys.argv[1] if len(sys.argv) > 1 else 'real4'
cols = ['factor', f'{u}_stk', f'{u}_全_share', f'{u}_全_ex', f'{u}_内_ex', f'{u}_外_ex', f'{u}_全_lift', f'{u}_外_lift', f'{u}_recall']
x = df.select(cols).rename({c: c.replace(u + '_', '') for c in cols}).with_columns(pl.col(pl.Float64).round(3))
with pl.Config(tbl_rows=200, tbl_width_chars=250, fmt_str_lengths=28, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    print(x.sort('全_ex'))
