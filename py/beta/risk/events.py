# 标题条件 (conds.py 解析 Cond.hpp) → 事件 (i, b = 基准行, cond); 去重: 同股同条件 20 个交易日内只记首次
import numpy as np, polars as pl
import core
from common import CACHE
from conds import expr, parse as parse_conds

_notices = None
def notices():
    global _notices
    if _notices is None:
        n = pl.read_parquet(f'{CACHE}/notices.parquet')
        n = n.with_columns(pl.col('code').replace_strict(core.code_ix, default=-1).alias('i'))
        n = n.filter(pl.col('i') >= 0)
        b = core.reaction(n['d'].to_numpy(), n['minute'].to_numpy())
        _notices = n.with_columns(pl.Series('b', b))
    return _notices

def dedup(ev, gap=20):
    ev = ev.sort(['cond', 'i', 'b'])
    c = ev['cond'].to_numpy(); i = ev['i'].to_numpy(); b = ev['b'].to_numpy()
    keep = np.zeros(len(b), bool); last_c, last_i, last_b = None, -1, -10**9
    for k in range(len(b)):
        if c[k] != last_c or i[k] != last_i or b[k] - last_b > gap:
            keep[k] = True; last_c, last_i, last_b = c[k], i[k], b[k]
    return ev.filter(pl.Series(keep))

def title_events(conds):
    n = notices()
    parts = []
    for c in conds:
        hit = n.filter(expr(c['any']) & ~expr(c['none']))
        parts.append(hit.select('i', 'b', 'd', 'title').with_columns(pl.lit(c['name']).alias('cond')))
    return dedup(pl.concat(parts))

# 研究中试过的候选标题条件 (发现阶段得来; 内控否定 / 延期披露定期报告 / 司法执行 已入条件表, 调查通知书 并入 立案; 业绩预告更正 / 股价异动问询 无效; 撤销警示 = 对照)
EXTRA = [
    dict(name='调查通知书', group='处罚', any='调查通知书|立案调查通知', none='结案|终止调查|撤销|进展'),
    dict(name='延期披露定期报告', group='治理', any='延期披露&年度报告|延期披露&年报|延期披露&定期报告|推迟披露&年度报告|变更&年度报告&披露时间&延期', none='更正|延期回复'),
    dict(name='司法执行', group='经营', any='执行裁定|执行通知书|强制执行|被执行|执行案件', none='失信|终结|撤销|解除|执行完毕|董事会|股东会'),
    dict(name='业绩预告更正', group='业绩', any='业绩预告更正|业绩预告修正|业绩快报更正|业绩快报修正|业绩预告的更正|业绩预告的修正', none=''),
    dict(name='内控否定', group='审计', any='内部控制&否定意见|内控&否定意见|内部控制&无法表示', none='消除'),
    dict(name='股价异动问询', group='监管', any='异常波动问询函|异动问询函|股价异动', none='回函|复函|回复'),
    dict(name='撤销警示 (对照)', group='对照', any='撤销&风险警示', none='可能|申请'),
]
