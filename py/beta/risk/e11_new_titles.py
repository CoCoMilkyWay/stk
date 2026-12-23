# 新标题条件候选 (发现阶段得来) → 事件研究 + 事件窗状态
import numpy as np, polars as pl, core, events, evalr, statefx as s, facs, warnings
from common import CACHE
warnings.filterwarnings('ignore')
NEW = events.EXTRA
ev = events.title_events(NEW)
r = evalr.tag(core.study(ev.select('i', 'b', 'cond')))
print('== 事件研究 全市场'); evalr.show(evalr.table(r))
print('== 事件研究 小盘400'); evalr.show(evalr.table(r.filter(pl.col('small4'))))
rows = []
for c in NEW:
    e = ev.filter(pl.col('cond') == c['name'])
    for k in (60, 250):
        rows.append(s.row(f"{c['name']}≤{k}d", facs.event_matrix(e, k), ('all', 'real4', 'real')))
df = pl.DataFrame(rows)
cols = ['factor'] + [f'{u}_{x}' for u in ('all', 'real4', 'real') for x in ('n', '内_ex', '外_ex', '全_lift')]
with pl.Config(tbl_rows=50, tbl_width_chars=300, fmt_str_lengths=22, float_precision=3, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    print(df.select(cols))
ev.write_parquet(f'{CACHE}/ev_new.parquet')
