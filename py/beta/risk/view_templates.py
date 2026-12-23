import polars as pl, sys
from common import CACHE
r = pl.read_parquet(f'{CACHE}/r_tmpl.parquet')
def agg(df):
    return df.group_by('cond').agg(pl.len().alias('n'), pl.col('i').n_unique().alias('stk'),
        pl.col('g20').mean().alias('m20'), pl.col('g20').median().alias('d20'), pl.col('g60').mean().alias('m60'),
        pl.col('o1').median().alias('o1'), pl.col('crash').mean().alias('cr'),
        pl.col('g20').filter(pl.col('y') < 2021).mean().alias('m20_in'), pl.col('g20').filter(pl.col('y') >= 2021).mean().alias('m20_out'),
        (pl.col('y') < 2021).sum().alias('n_in'), (pl.col('y') >= 2021).sum().alias('n_out'))
which = sys.argv[1] if len(sys.argv) > 1 else 'all'
x = r if which == 'all' else r.filter(pl.col(which))
t = agg(x).filter((pl.col('n') >= (30 if which == 'all' else 15)) & (pl.col('stk') >= 15))
t = t.filter((pl.col('m20_in') < -0.02) & (pl.col('m20_out') < -0.02)).sort('m20')
with pl.Config(tbl_rows=150, tbl_width_chars=300, fmt_str_lengths=70, float_precision=3, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    print(t.head(150))
