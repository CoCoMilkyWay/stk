# 池级 (择时) 风险: 信号 (行 r 收盘可知) → 小盘池其后 20 日收益 / 回撤, 按信号五分位
import numpy as np, polars as pl, core, statefx as s, warnings
warnings.filterwarnings('ignore')
D = core.D
o, e, r1, cs = s._order()
pick = e & (np.cumsum(e, axis=1) <= 100)
k = pick.sum(1); daily = np.where(k > 0, (r1 * pick).sum(1) / np.maximum(k, 1), 0.0)
mk = np.nanmean(np.where(s.base_elig[:-1], s.ret1[:-1], np.nan), axis=1); mk = np.append(mk, 0); mk = np.nan_to_num(mk)
nav = np.cumprod(1 + daily); mnav = np.cumprod(1 + mk)
def fwd(x, h=20):
    f = np.full(D, np.nan); f[:-h] = x[h:] / x[:-h] - 1; return f
f_pool = fwd(nav); f_rel = fwd(nav / mnav)
def past(x, h):
    p = np.full(D, np.nan); p[h:] = x[h:] / x[:-h] - 1; return p
# 池成员按原序的行 (行 r 的池)
P = np.zeros((D, core.N), bool); np.put_along_axis(P, o, pick, axis=1)
ld = core.limdn
sig = {
  '池相对全市场 20日超额': past(nav / mnav, 20),
  '池相对全市场 60日超额': past(nav / mnav, 60),
  '池相对全市场 250日超额': past(nav / mnav, 250),
  '池 20日收益': past(nav, 20),
  '池内跌停占比 (5日均)': np.convolve((ld & P).sum(1) / np.maximum(P.sum(1), 1), np.ones(5) / 5, 'same'),
  '全市场跌停只数 (5日均)': np.convolve((ld & s.base_elig).sum(1).astype(float), np.ones(5) / 5, 'same'),
  '池成交额/全市场成交额 (20日)': None,
  '池市值中位 / 全市场中位': np.array([np.nanmedian(core.mcap[r, P[r]]) / np.nanmedian(core.mcap[r, s.base_elig[r]]) if P[r].any() else np.nan for r in range(D)]),
}
amt = np.nan_to_num(np.where(core.traded, core.amount, 0.0))
pa = (amt * P).sum(1); ma = (amt * s.base_elig).sum(1)
sig['池成交额/全市场成交额 (20日)'] = np.convolve(pa, np.ones(20), 'same') / np.maximum(np.convolve(ma, np.ones(20), 'same'), 1)
rows = []
lo = s.START_ROW + 250
for name, x in sig.items():
    for per, a, b in [('全', lo, D - 20), ('内', lo, s.SPLIT_ROW), ('外', s.SPLIT_ROW, D - 20)]:
        xs = x[a:b]; ok = np.isfinite(xs)
        q = np.nanquantile(xs, [0.2, 0.8])
        top = ok & (xs >= q[1]); bot = ok & (xs <= q[0])
        rows.append(dict(信号=name, 期=per, 高五分位_池20日=np.nanmean(f_pool[a:b][top]), 低五分位_池20日=np.nanmean(f_pool[a:b][bot]),
                         高_相对=np.nanmean(f_rel[a:b][top]), 低_相对=np.nanmean(f_rel[a:b][bot]), 全_相对=np.nanmean(f_rel[a:b])))
with pl.Config(tbl_rows=60, tbl_width_chars=220, fmt_str_lengths=24, float_precision=4, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    print(pl.DataFrame(rows))
