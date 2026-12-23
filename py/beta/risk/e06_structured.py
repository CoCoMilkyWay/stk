import polars as pl, core, evalr, events, structured, warnings
from common import CACHE
warnings.filterwarnings('ignore')
ev = events.dedup(structured.all_events())
ev.write_parquet(f'{CACHE}/ev_struct.parquet')
r = evalr.tag(core.study(ev))
r.write_parquet(f'{CACHE}/r_struct.parquet')
print('== 全市场'); evalr.show(evalr.table(r))
print('== 小盘400'); evalr.show(evalr.table(r.filter(pl.col('small4')), min_n=10))
