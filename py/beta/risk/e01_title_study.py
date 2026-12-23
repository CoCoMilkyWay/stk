import polars as pl, core, evalr
from common import CACHE
ev = pl.read_parquet(f'{CACHE}/ev_title.parquet')
r = evalr.tag(core.study(ev.select('i','b','cond')))
r.write_parquet(f'{CACHE}/r_title.parquet')
print('base crash rate all / small:', evalr.base_rates())
print('== 全市场'); evalr.show(evalr.table(r))
print('== 小盘400'); evalr.show(evalr.table(r.filter(pl.col('small4')), min_n=10))
