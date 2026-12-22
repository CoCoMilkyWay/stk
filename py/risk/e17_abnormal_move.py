import numpy as np, polars as pl, core, events, evalr, statefx as s, facs, warnings
from common import CACHE
warnings.filterwarnings('ignore')
NEW = [dict(name='股价异常波动', group='监管', any='交易异常波动|股价异动|股票异动|异常波动公告|异常波动的公告', none='问询|回函|复函|更正|核查|严重异常波动|停牌'),
       dict(name='变更募资用途', group='经营', any='变更&募集资金&用途|变更募集资金投资项目|终止&募集资金投资项目|终止部分募投', none='核查意见|保荐|独立意见|实施主体|实施地点|延期')]
ev = events.title_events(NEW)
r = evalr.tag(core.study(ev.select('i', 'b', 'cond')))
U = s.universe('real4'); r = r.with_columns(pl.Series('real4', U[r['b'].to_numpy(), r['i'].to_numpy()]))
print('全市场'); evalr.show(evalr.table(r))
print('真池400'); evalr.show(evalr.table(r.filter(pl.col('real4'))))
base = s.fast_bt()
for c in NEW:
    e = ev.filter(pl.col('cond') == c['name'])
    for k in (5, 10, 20, 60):
        M = facs.event_matrix(e, k); rr = s.fast_bt(M)
        print(c['name'], k, {p: round(rr[p]['ann'] - base[p]['ann'], 4) for p in rr}, 'share', round(float((M & s.universe('real'))[s.START_ROW:].sum() / s.universe('real')[s.START_ROW:].sum()), 4))
ev.write_parquet(f'{CACHE}/ev_new2.parquet')
