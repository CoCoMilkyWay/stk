# 候选因子总表 (状态 + 标题事件窗 + 结构化事件窗), 缓存成 bool 矩阵 npz
import numpy as np, polars as pl, core, facs, os
from common import CACHE
OUT = f'{CACHE}/cands.npz'
TITLE_WIN = {'可能*ST': 250, '无法按期披露': 120, '面值退市提示': 60, '可能终止上市': 60, '重大违法退市': 250, '失信被执行': 250, '债务逾期': 250, '审计非标': 250,
             '持续经营': 250, '纪律处分': 250, '停牌核查': 60, '交易风险提示': 60, '股份司法拍卖': 120, '立案': 250, '关键人员失联': 120, '账户冻结': 120, '股份冻结': 120,
             '重大损失': 120, '资质丧失': 120, '经营受严重影响': 120, '资产查封': 120, '处罚事先告知': 250, '可能暂停上市': 250, '诉讼仲裁': 60, '商誉减值': 120}
STRUCT_WIN = {'龙虎榜换手率': 20, '龙虎榜净卖>10%': 20, '龙虎榜跌幅偏离': 20, '龙虎榜3日涨幅': 20, '快报净资产<0': 120, '户数+30%': 60}
def build():
    if os.path.exists(OUT):
        z = np.load(OUT); return {k: z[k] for k in z.files}
    F = facs.build()
    et = pl.read_parquet(f'{CACHE}/ev_title.parquet')
    for c, k in TITLE_WIN.items():
        F[f'{c}≤{k}d'] = facs.event_matrix(et.filter(pl.col('cond') == c), k)
    es = pl.read_parquet(f'{CACHE}/ev_struct.parquet')
    for c, k in STRUCT_WIN.items():
        F[f'{c}≤{k}d'] = facs.event_matrix(es.filter(pl.col('cond') == c), k)
    np.savez_compressed(OUT, **F)
    return F
