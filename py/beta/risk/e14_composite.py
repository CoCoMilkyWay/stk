import numpy as np, polars as pl, cands_ext, statefx as s, warnings
warnings.filterwarnings('ignore')
F = cands_ext.build()
A = ['近5日有跌停', '近20日复牌 (停≥5日)', '可能终止上市≤60d', '股价<2元', '近60日曾ST', '审计非标≤250d', '日均额<500万', '龙虎榜净卖>10%≤20d',
     '市值<6亿', '额放大>3倍', '净资产<0', '近250日曾ST', '无法按期披露≤120d', '应收/营收>100%']
B = ['快报净资产<0≤120d', '可能暂停上市≤250d', '内控否定≤250d', '亏损且营收<1亿 (TTM)', '延期披露定期报告≤60d', '股份司法拍卖≤120d', '龙虎榜3日涨幅≤20d',
     '重大违法退市≤250d', '重大损失≤120d', '处罚事先告知≤250d', '持续经营≤250d', '近10日涨停≥4', '调查通知书≤60d', '龙虎榜换手率≤20d', '近5日涨停≥3', '可能*ST≤250d', '面值退市提示≤60d']
C = ['立案≤250d', '司法执行≤60d', '交易风险提示≤60d', '失信被执行≤250d', '股份冻结≤120d', '账户冻结≤120d']
U = s.universe('real')
def run(name, keys, lag=1):
    M = np.zeros_like(F[keys[0]])
    for k in keys: M |= F[k]
    r = s.fast_bt(M, lag=lag)
    return dict(组合=name, 因子数=len(keys), 剔行=float((M & U)[s.START_ROW:].sum() / U[s.START_ROW:].sum()),
                全=r['全']['ann'], 内=r['内']['ann'], 外=r['外']['ann'], mdd=r['全']['mdd'], 外mdd=r['外']['mdd'], 暴跌率=r['全']['crash'])
b = s.fast_bt()
rows = [dict(组合='基准', 因子数=0, 剔行=0.0, 全=b['全']['ann'], 内=b['内']['ann'], 外=b['外']['ann'], mdd=b['全']['mdd'], 外mdd=b['外']['mdd'], 暴跌率=b['全']['crash'])]
rows += [run('A', A), run('A+B', A + B), run('A+B+C', A + B + C), run('A (lag0)', A, 0), run('A+B (lag2)', A + B, 2)]
# 只用非价量 (事件 + 基本面) 的
NP = [k for k in A + B if not any(x in k for x in ['跌停', '涨停', '额', '龙虎榜', '股价', '市值', '复牌'])]
rows.append(run('A+B 非价量', NP))
PV = [k for k in A + B if k not in NP]
rows.append(run('A+B 仅价量', PV))
df = pl.DataFrame(rows)
with pl.Config(tbl_rows=50, tbl_width_chars=200, float_precision=4, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
    print(df)
print('非价量:', NP); print('价量:', PV)
