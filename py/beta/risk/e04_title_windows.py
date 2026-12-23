import numpy as np, polars as pl, statefx as s, facs, warnings, sys
from common import CACHE
warnings.filterwarnings('ignore')
ev = pl.read_parquet(f'{CACHE}/ev_title.parquet')
k = int(sys.argv[1])
rows = []
for c in ev['cond'].unique().sort().to_list():
    e = ev.filter(pl.col('cond') == c)
    rows.append(s.row(f'{c} ≤{k}d', facs.event_matrix(e, k)))
df = s.show(rows)
df.write_parquet(f'{CACHE}/exp4_{k}.parquet')
