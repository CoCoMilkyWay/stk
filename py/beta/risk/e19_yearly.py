# 逐年: 基准池 vs 剔 A 组 (非价量 / 全部) 的年收益差
import numpy as np, polars as pl, cands_ext, statefx as s, core, warnings
warnings.filterwarnings('ignore')
F = cands_ext.build()
A = ['近5日有跌停', '近20日复牌 (停≥5日)', '可能终止上市≤60d', '股价<2元', '近60日曾ST', '审计非标≤250d', '日均额<500万', '龙虎榜净卖>10%≤20d',
     '市值<6亿', '额放大>3倍', '净资产<0', '近250日曾ST', '无法按期披露≤120d', '应收/营收>100%']
NP = ['可能终止上市≤60d', '近60日曾ST', '审计非标≤250d', '净资产<0', '近250日曾ST', '无法按期披露≤120d', '应收/营收>100%', '快报净资产<0≤120d', '可能暂停上市≤250d',
      '内控否定≤250d', '亏损且营收<1亿 (TTM)', '延期披露定期报告≤60d', '股份司法拍卖≤120d', '重大违法退市≤250d', '重大损失≤120d', '处罚事先告知≤250d', '持续经营≤250d',
      '调查通知书≤60d', '可能*ST≤250d', '面值退市提示≤60d']
def M(keys):
    m = np.zeros_like(F[keys[0]])
    for k in keys: m |= F[k]
    return m
years = sorted(set(core.yr[s.START_ROW:]))
per = []
for y in years:
    lo = int(np.searchsorted(core.dates, np.datetime64(f'{y}-01-01'))); hi = min(int(np.searchsorted(core.dates, np.datetime64(f'{y + 1}-01-01'))), core.D - 1)
    per.append((str(y), max(lo, s.START_ROW), hi))
b = s.fast_bt(periods=per); a = s.fast_bt(M(A), periods=per); n = s.fast_bt(M(NP), periods=per)
rows = [dict(年=p, 基准=b[p]['ann'], 剔A=a[p]['ann'] - b[p]['ann'], 剔非价量=n[p]['ann'] - b[p]['ann'], 基准回撤=b[p]['mdd'], 剔A回撤=a[p]['mdd']) for p, _, _ in per]
with pl.Config(tbl_rows=20, float_precision=3, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    print(pl.DataFrame(rows))
