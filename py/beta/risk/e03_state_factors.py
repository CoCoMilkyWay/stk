import numpy as np, statefx as s, facs, warnings
from common import CACHE
warnings.filterwarnings('ignore')
F = facs.build()
rows = [s.row(k, v) for k, v in F.items()]
df = s.show(rows)
df.write_parquet(f'{CACHE}/exp3.parquet')
