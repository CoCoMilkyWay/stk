# 研究环境的缓存一次建齐 (py/beta/risk/cache; 已在的件跳过, 源数据或条件表变了删掉对应件 / 整个 cache 重建)
#   面板 panel → 公告 notices → 基准 / 暴跌段 (core 首次导入时建) → 基本面 fund → 系统预警近似 warn
#   → 事件: 标题条件 ev_title / 结构化 ev_struct / 候选标题 ev_new → 候选因子矩阵 cands / cands_ext
import os, sys
import polars as pl
from common import CACHE

def need(name):
    return not os.path.exists(f'{CACHE}/{name}')

if __name__ == '__main__':
    import panel, notices
    if need('panel.npz'): panel.build()
    if need('notices.parquet'): notices.build()
    import core, fund
    if need('fund.npz'): fund.build()
    import warn, events, structured, conds, cands, cands_ext
    warn.build()
    if need('ev_title.parquet'): events.title_events(conds.parse()).write_parquet(f'{CACHE}/ev_title.parquet')
    if need('ev_struct.parquet'): events.dedup(structured.all_events()).write_parquet(f'{CACHE}/ev_struct.parquet')
    if need('ev_new.parquet'): events.title_events(events.EXTRA).write_parquet(f'{CACHE}/ev_new.parquet')
    cands.build()
    cands_ext.build()
    print('cache 就绪:', sorted(os.listdir(CACHE)))
