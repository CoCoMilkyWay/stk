# 可独立重跑的语义复核。前序计不同反应日，状态只用公告反应前能知道的值。
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE
from e23_validate import validate
from titlelab import Lab, match
from wording import bank


# 名称、触发标题、对照宽条件、行情、历史标题、观察窗、最少不同反应日数
RULES = [
    ('异动换手峰值', '原:股价异常波动', '原:股价异常波动', '峰值', '', 0, 0),
    ('普通异动峰值', '普通异动', '原:股价异常波动', '峰值', '', 0, 0),
    ('普通异动高换手', '普通异动', '原:股价异常波动', '换手30', '', 0, 0),
    ('异动前多板', '交易异常波动', '原:股价异常波动', '多板换手', '', 0, 0),
    ('普通异动高位低开', '普通异动', '原:股价异常波动', '高位低开', '', 0, 0),
    ('异动复函创新高', '异动复函', '原:股价异常波动', '新高换手', '', 0, 0),
    ('异动复函前涨停', '异动复函', '原:股价异常波动', '昨板换手', '', 0, 0),
    ('异动复函密集涨停', '异动复函', '原:股价异常波动', '四板换手', '', 0, 0),
    ('异动问询复函', '异动问询复函', '原:股价异常波动', '换手20', '', 0, 0),
    ('异动暨提示', '异动暨警示', '原:股价异常波动', '净', '', 0, 0),
    ('异动及提示', '异动及警示', '原:股价异常波动', '净', '', 0, 0),
    ('两回复后暨提示', '异动暨警示', '原:股价异常波动', '净', '异动问询复函', 60, 2),
    ('两回复后提示', '异动并警示', '原:股价异常波动', '净', '异动问询复函', 60, 2),
    ('前次异动后提示', '异动风险链', '原:交易风险提示', '净', '普通异动', 5, 1),
    ('纯交易风险提示', '股票交易警示', '原:交易风险提示', '', '', 0, 0),
    ('高位交易警示', '股票交易警示', '原:交易风险提示', '高位换手', '', 0, 0),
    ('交易警示高换手', '股票交易警示', '原:交易风险提示', '换手20', '', 0, 0),
    ('交易风险换手突增', '原:交易风险提示', '原:交易风险提示', '换手突增', '', 0, 0),
    ('交易风险高换手', '原:交易风险提示', '原:交易风险提示', '换手20', '', 0, 0),
    ('前次提示后交易警示', '原:交易风险提示', '原:交易风险提示', '换手20', '风险提示', 60, 1),
    ('重复交易警示', '异动风险链', '原:交易风险提示', '换手20', '异动风险链', 60, 1),
    ('严重异动高换手', '严重异动', '原:交易风险提示', '换手20', '', 0, 0),
    ('严重异动并提示', '严重异动提示', '原:交易风险提示', '换手10', '', 0, 0),
    ('非控股大股东预披露', '大股东预披露', '原:大股东减持', '换手10', '', 0, 0),
    ('非控股大股东预披露20', '大股东预披露', '原:大股东减持', '换手20', '', 0, 0),
    ('实控人预披露20', '控制人预披露', '原:控股股东减持', '换手20', '', 0, 0),
    ('减持预披露新高', '减持预披露', '原:大股东减持', '月新高换手', '', 0, 0),
    ('提示后减持', '减持股份', '原:大股东减持', '放量未封', '风险提示', 5, 1),
    ('提示后减持预披露', '减持预披露', '原:大股东减持', '放量未封', '异动风险链', 5, 1),
    ('异动后减持', '股东减持', '原:大股东减持', '换手20', '交易异常波动', 5, 1),
    ('异动后减持预披露', '减持预披露', '原:大股东减持', '换手20', '普通异动', 5, 1),
    ('董监高减持放量', '原:董监高减持', '原:董监高减持', '多板放量', '', 0, 0),
    ('立案告知书', '公司立案告知书', '原:立案', '', '', 0, 0),
    ('旧式调查通知', '公司调查通知书', '原:立案', '', '', 0, 0),
    ('仅股东立案', '仅股东立案', '原:立案', '', '', 0, 0),
    ('实控人刑事留置', '实控人刑事留置', '原:关键人员失联', '普通', '', 0, 0),
    ('问询后退市预警', '退市预警', '原:可能*ST', '净', '问询函', 250, 1),
    ('定报问询后退市预警', '退市预警', '原:可能*ST', '净', '定报问询', 250, 1),
    ('首次退市预警', '首提退市预警', '原:可能*ST', '', '', 0, 0),
    ('退市再提示', '退市再提示', '原:可能*ST', '', '', 0, 0),
    ('退市再提示后异动', '交易异常波动', '原:股价异常波动', '普通亏损', '退市再提示', 60, 1),
    ('退市预警后春季异动', '普通异动', '原:股价异常波动', '普通春季', '原:可能*ST', 60, 1),
    ('异动后退市预警', '原:可能*ST', '原:可能*ST', '普通', '交易异常波动', 120, 1),
    ('被动减持后延期', '原:延期披露定期报告', '原:延期披露定期报告', '普通', '原:被动减持平仓', 60, 1),
    ('股份冻结后延期', '年度披露延期', '原:延期披露定期报告', '普通', '原:股份冻结', 120, 1),
    ('股东被迫处置后延期', '年度披露延期', '原:延期披露定期报告', '普通', '股东被迫处置', 120, 1),
    ('低价年报延期', '年度披露延期', '原:延期披露定期报告', '普通低价', '', 0, 0),
    ('诉讼后预亏', '原:业绩预亏', '原:业绩预亏', '普通年报前', '原:诉讼仲裁', 250, 2),
    ('内控明确否定', '内控明确否定', '原:内控否定', '普通', '', 0, 0),
    ('财报无法表示', '财报无法表示', '原:审计非标', '普通', '', 0, 0),
    ('单独ST', '单独ST', '原:ST', '普通', '', 0, 0),
    ('ST停牌', 'ST停牌', '原:ST', '', '', 0, 0),
    ('仅退市警示落地', '仅退市警示落地', '原:*ST', '', '', 0, 0),
    ('重组未获通过', '重组未获通过', '原:审核未通过', '', '', 0, 0),
    ('账户冻结', '原:账户冻结', '原:账户冻结', '', '', 0, 0),
]


def conditions(l, b, i):
    a = l.a
    p = b - 1
    normal = (b > 0) & (a['st_level'][p, i] == 0)
    clean = normal & (a['flt_warn'][p, i] == 0) & (a['list_age'][p, i] >= 365)
    traded = clean & (b >= 60) & (a['ts_valid'][b, i] > 0)
    month = l.dates[b].astype('datetime64[M]').astype(int) % 12 + 1
    turn = a['turn_day'][b, i]
    close = a['close_day'][b, i]
    g = a['g']
    ret = g[b, i]
    prev = b[:, None] - np.arange(1, 61)
    h = a['turn_day'][prev, i[:, None]]
    boards = a['lb_entry_ok'][prev, i[:, None]] == 2
    high = g[prev, i[:, None]]
    busy = h[:, :5].mean(1) >= .10
    return {
        '': np.ones(len(i), bool), '普通': normal, '净': clean,
        '普通春季': normal & (month >= 3) & (month <= 4),
        '普通年报前': normal & (month <= 4),
        '普通亏损': normal & (a['pl_np_ttm'][p, i] < 0),
        '普通低价': normal & (close > 0) & (close < 3),
        '峰值': traded & busy & (turn > h[:, :20].max(1)),
        '换手突增': traded & busy & (turn >= 4 * h[:, :20].mean(1)),
        '多板换手': traded & (turn >= .30) & (boards[:, :20].sum(1) >= 2),
        '高位低开': traded & (ret / g[b - 10, i] > 1.6) & (a['open_day'][b, i] < .96 * a['pre_close'][p, i]),
        '新高换手': traded & (turn >= .20) & (ret > high.max(1)),
        '月新高换手': traded & (turn >= .25) & (ret > high[:, :20].max(1)),
        '昨板换手': traded & (turn >= .15) & boards[:, 0],
        '四板换手': traded & (turn >= .20) & (boards[:, :5].sum(1) >= 4),
        '高位换手': traded & (turn >= .20) & (ret / g[b - 20, i] > 1.6),
        '多板放量': traded & (turn >= 4 * h.mean(1)) & (boards.sum(1) >= 2),
        '放量未封': traded & (turn >= .15) & ~(close >= a['lim_up'][p, i]),
        **{f'换手{t}': traded & (turn >= t / 100) for t in [10, 20, 30]},
    }


def signals(l, hits):
    result = {}
    for name, anchor, parent, state, prior, d, count in RULES:
        ix = hits[anchor]
        ix = ix[l.before_open[ix]]
        if state:
            ix = ix[conditions(l, l.b[ix], l.i[ix])[state]]
        if prior:
            keys = np.unique(l.key[hits[prior]])
            t = l.key[ix]
            ix = ix[np.searchsorted(keys, t) - np.searchsorted(keys, t - d) >= count]
        result[name] = ix
        result[parent] = hits[parent][l.before_open[hits[parent]]]
    return result


def main():
    l = Lab()
    rules = bank()
    selected = {k for _, a, p, _, q, _, _ in RULES for k in (a, p, q) if k}
    hits = match(l.n, {k: rules[k] for k in selected})
    sig = signals(l, hits)
    out = []
    for name, ix in sig.items():
        ev = l.events(ix)
        for pool in ('all', 's400'):
            part = l.sample(ev, pool)
            if part.height:
                out.append(part.with_columns(pl.lit(name).alias('name'), pl.lit(pool).alias('pool')))
    data = pl.concat(out)
    data.write_parquet(Path(CACHE) / 'audit_events.parquet')
    np.savez(Path(CACHE) / 'audit_hits.npz', **sig)
    stats = validate(data, l)
    stats.write_csv(Path(CACHE) / 'audit.csv')
    pl.DataFrame([dict(name=n, anchor=k, parent=p, state=s, prior=prior, days=d, count=r,
                       any=rules[k][0], none=rules[k][1], prior_any=rules.get(prior, ('', ''))[0],
                       prior_none=rules.get(prior, ('', ''))[1]) for n, k, p, s, prior, d, r in RULES]
                 ).write_csv(Path(CACHE) / 'audit_rules.csv')
    print('候选及父规则', len(sig), '分池事件', len(data))


if __name__ == '__main__':
    main()
