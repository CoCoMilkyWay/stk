# C++ 新增数据条件的 Python 镜像: 首次触及 (此前 fresh 行未亮) 的事件 → 事件研究 + 按 hold 标记的池剔除
import numpy as np, polars as pl, core, evalr, statefx as s, facs, cands_ext, warnings
from common import CACHE
warnings.filterwarnings('ignore')
F = cands_ext.build()
D, N = core.D, core.N
def first_entry(M, fresh=60):
    """M 由灭转亮且此前 fresh 行未亮的行 → 事件 (i, b = 该行)"""
    pa = facs.past_any(M, fresh + 1)
    prev = np.vstack([np.zeros((1, N), bool), pa[:-1]])
    E = M & ~prev
    E[:fresh] = False
    r, i = np.where(E)
    return pl.DataFrame({'i': i, 'b': r})
c = core.ffill(np.where(core.traded, core.close, np.nan))
st = core.st > 0
uncap = np.zeros((D, N), bool); uncap[1:] = st[:-1] & ~st[1:] & core.traded[1:]
defs = {
  '净资产转负': (F['净资产<0'], 60, 250), '负债率>90%': (F['资产负债率>90%'], 60, 250), '亏损且营收<1亿': (F['亏损且营收<1亿 (TTM)'], 60, 250),
  '成交额放大': (F['额放大>3倍'], 60, 20), '成交额枯竭': (F['日均额<500万'], 60, 60), '股价<2元': (c < 2, 60, 60),
  '跌停': (core.limdn, 20, 5), '涨停潮': (F['近10日涨停≥4'], 60, 10),
}
FD = np.load(f'{CACHE}/fund.npz')
defs['应收>营收'] = (FD['bs_accounts_receivable'] > FD['ttm_total_operating_revenue_ttm'], 60, 250)
evs = []
for k, (M, fresh, hold) in defs.items():
    evs.append(first_entry(M, fresh).with_columns(pl.lit(k).alias('cond')))
r0, i0 = np.where(uncap); evs.append(pl.DataFrame({'i': i0, 'b': r0 - 1}).with_columns(pl.lit('摘帽').alias('cond'))); defs['摘帽'] = (None, 0, 60)
ev = pl.concat(evs)
r = evalr.tag(core.study(ev))
U = s.universe('real4'); r = r.with_columns(pl.Series('real4', U[r['b'].to_numpy(), r['i'].to_numpy()]))
print('全市场'); evalr.show(evalr.table(r))
print('真池400'); evalr.show(evalr.table(r.filter(pl.col('real4'))))
base = s.fast_bt()
for k, (_, _, hold) in defs.items():
    M = facs.event_matrix(ev.filter(pl.col('cond') == k), hold)
    rr = s.fast_bt(M)
    print(f'{k:10s} hold {hold:3d}', {p: round(rr[p]['ann'] - base[p]['ann'], 4) for p in rr})
