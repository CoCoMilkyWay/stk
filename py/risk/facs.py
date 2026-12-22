# 候选风控因子 (状态, 行 r 收盘可知) 库
import numpy as np, polars as pl, core
from common import CACHE
D, N = core.D, core.N
FD = np.load(f'{CACHE}/fund.npz')
f = {k: FD[k] for k in FD.files}
rev = f['ttm_total_operating_revenue_ttm']; np_ = f['ttm_net_profit_to_parent_shareholders_ttm']; tp = f['ttm_total_profit_ttm']
cfo = f['ttm_net_cffoa_ttm']; nonrec = f['nonrec_ttm']; ded = np_ - np.nan_to_num(nonrec)
imp = np.nan_to_num(f['ttm_asset_impairment_loss_ttm']) + np.nan_to_num(f['ttm_credit_impairment_loss_ttm'])
eq = f['bs_total_equity_to_parent_shareholders']; ta = f['bs_total_assets']; tl = f['bs_total_liabilities']
gw = np.nan_to_num(f['bs_goodwill']); orc = np.nan_to_num(f['bs_other_receivables']); arc = np.nan_to_num(f['bs_accounts_receivable'])
fy_rev = f['fy_total_operating_revenue_ttm']; fy_np = f['fy_net_profit_to_parent_shareholders_ttm']; fy_tp = f['fy_total_profit_ttm']
loss_years = f['loss_years']
mon = (core.dates.astype('datetime64[M]').astype(int) % 12 + 1)[:, None]
main = (core.board == 0)[None, :]

def past_any(M, k):
    """行 r 往前 k 行 (含 r) 内 M 为真"""
    c = np.vstack([np.zeros((1, N)), np.cumsum(M, 0)])
    lo = np.maximum(np.arange(D) + 1 - k, 0)
    return (c[np.arange(D) + 1] - c[lo]) > 0

def event_matrix(ev, k):
    """事件 (i, b) → 行 b+1 … b+k 标记 (事件基准行之后, 即反应日起 k 日)"""
    M = np.zeros((D, N), bool)
    i = ev['i'].to_numpy(); b = ev['b'].to_numpy()
    ok = (b >= 0) & (b + 1 < D)
    M[b[ok] + 1, i[ok]] = True
    return past_any(M, k)

def build():
    F = {}
    F['亏损且营收<1亿 (TTM)'] = (np_ < 0) & (rev < 1e8)
    F['亏损且营收<3亿 (TTM)'] = (np_ < 0) & (rev < 3e8)
    F['扣非亏且营收<3亿 (TTM)'] = (ded < 0) & (rev < 3e8)
    F['利润总额亏且营收<3亿 (TTM)'] = (tp < 0) & (rev < 3e8)
    F['亏损 (TTM)'] = np_ < 0
    F['扣非亏损 (TTM)'] = ded < 0
    F['连续2年亏损'] = loss_years >= 2
    F['连续3年亏损'] = loss_years >= 3
    F['年报亏 且 TTM 亏'] = (fy_np < 0) & (np_ < 0)
    F['净资产<0'] = eq < 0
    F['净资产<1亿'] = eq < 1e8
    F['资产负债率>80%'] = tl / ta > 0.8
    F['资产负债率>90%'] = tl / ta > 0.9
    F['经营现金流<0 且亏损'] = (cfo < 0) & (np_ < 0)
    F['减值/净资产>20%'] = imp / np.where(eq > 0, eq, np.nan) > 0.2
    F['商誉/净资产>50%'] = gw / np.where(eq > 0, eq, np.nan) > 0.5
    F['其他应收/总资产>10%'] = orc / ta > 0.10
    F['应收/营收>100%'] = arc / rev > 1.0
    F['年报季(1-4月) 且 TTM亏损'] = (mon <= 4) & (np_ < 0)
    F['年报季 且 亏损且营收<3亿'] = (mon <= 4) & (np_ < 0) & (rev < 3e8)
    F['年报季 且 扣非亏且营收<3亿'] = (mon <= 4) & (ded < 0) & (rev < 3e8)
    c = core.ffill(np.where(core.traded, core.close, np.nan))
    F['股价<2元'] = c < 2
    F['股价<1.5元'] = c < 1.5
    F['市值<5亿'] = core.mcap < 5e8
    F['市值<4亿'] = core.mcap < 4e8
    F['市值<3亿'] = core.mcap < 3e8
    st_any = core.st > 0
    F['近250日曾ST'] = past_any(st_any, 250) & ~st_any
    F['近60日曾ST'] = past_any(st_any, 60) & ~st_any
    ld = core.limdn
    F['近5日有跌停'] = past_any(ld, 5)
    F['近20日有2次跌停'] = (np.vstack([np.zeros((1, N)), np.cumsum(ld, 0)])[np.arange(D) + 1] - np.vstack([np.zeros((1, N)), np.cumsum(ld, 0)])[np.maximum(np.arange(D) + 1 - 20, 0)]) >= 2
    r20 = np.full((D, N), np.nan); r20[20:] = core.ac[20:] / core.ac[:-20] - 1
    F['20日涨>60%'] = r20 > 0.6
    F['20日涨>100%'] = r20 > 1.0
    F['20日跌>30%'] = r20 < -0.3
    lu = core.traded & (core.close >= core.ul - 1e-4)
    F['近10日涨停≥4'] = (np.vstack([np.zeros((1, N)), np.cumsum(lu, 0)])[np.arange(D) + 1] - np.vstack([np.zeros((1, N)), np.cumsum(lu, 0)])[np.maximum(np.arange(D) + 1 - 10, 0)]) >= 4
    susp = core.susp == 1
    F['近20日复牌 (停≥20日)'] = resumed(susp, 20, 20)
    F['近20日复牌 (停≥5日)'] = resumed(susp, 5, 20)
    return F

def resumed(susp, min_len, k):
    """停牌 ≥ min_len 个交易日后复牌, 复牌起 k 日"""
    M = np.zeros((D, N), bool)
    run = np.zeros(N, int)
    for r in range(D):
        resume = (~susp[r]) & (run >= min_len) & core.traded[r]
        M[r] = resume
        run = np.where(susp[r], run + 1, 0)
    return past_any(M, k)
