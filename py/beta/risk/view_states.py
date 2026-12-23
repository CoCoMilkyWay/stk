import polars as pl, sys, glob
fs = sys.argv[1:]
df = pl.concat([pl.read_parquet(f) for f in fs], how='diagonal_relaxed')
cols = ['factor']
for u in ['all', 'small4', 'small']:
    cols += [f'{u}_n', f'{u}_全_ex', f'{u}_内_ex', f'{u}_外_ex', f'{u}_全_lift', f'{u}_内_lift', f'{u}_外_lift']
df = df.select(cols).with_columns(pl.col(pl.Float64).round(3))
with pl.Config(tbl_rows=400, tbl_cols=30, tbl_width_chars=400, fmt_str_lengths=26, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    print(df.sort('small4_全_ex'))
