# 小盘池 (先剔系统已有预警) 剔除回测: 各组单独 / 累加 → 年化 / 回撤 / 暴跌数
import numpy as np, polars as pl, cands, statefx as s, warnings
warnings.filterwarnings('ignore')
F = cands.build()
G = {
 '退市警示': ['可能*ST≤250d', '无法按期披露≤120d', '可能终止上市≤60d', '面值退市提示≤60d', '重大违法退市≤250d', '快报净资产<0≤120d', '失信被执行≤250d', '净资产<0'],
 '交易类退市': ['股价<2元', '市值<5亿'],
 '价量过热': ['近10日涨停≥4', '20日涨>60%', '龙虎榜换手率≤20d'],
 '价量崩': ['20日跌>30%', '近5日有跌停'],
 '复牌摘帽': ['近20日复牌 (停≥20日)', '近60日曾ST'],
 '治理经营': ['立案≤250d', '股份司法拍卖≤120d', '债务逾期≤250d', '交易风险提示≤60d', '关键人员失联≤120d', '经营受严重影响≤120d'],
 '财务弱': ['亏损且营收<1亿 (TTM)', '资产负债率>90%'],
 '审计': ['审计非标≤250d', '持续经营≤250d'],
}
def union(keys):
    M = np.zeros_like(F[keys[0]])
    for k in keys: M |= F[k]
    return M
base = s.pool_bt()
def fmt(name, r):
    return dict(组=name, **{f'{p}_{k}': r[p][k] for p in ('全', '内', '外') for k in ('ann', 'mdd', 'crash')})
rows = [fmt('基准 (已剔预警)', base)]
for g, ks in G.items():
    rows.append(fmt('剔 ' + g, s.pool_bt(~union(ks))))
acc = []
for g, ks in G.items():
    acc += ks
    rows.append(fmt('累加 → ' + g, s.pool_bt(~union(acc))))
df = pl.DataFrame(rows)
with pl.Config(tbl_rows=50, tbl_width_chars=250, fmt_str_lengths=24, float_precision=3, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    print(df)
