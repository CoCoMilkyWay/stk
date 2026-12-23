# 同一股触发多条规则也只发一次信号，分别检查 20/60 日冷却和阈值附近的稳定性。
from itertools import product
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE
from e23_validate import cluster_p
from e25_audit import audit, mean, med
from titlelab import Lab, match, stats
from wording import bank

DIR = Path(CACHE)
MARKET = ['普通异动高位低开', '高位交易警示', '交易风险换手突增', '两回复后提示']
SMALL = ['普通异动峰值', '异动高换手月涨', '异动复函前涨停', '异动前多板']
GROUPS = {
    '全市场精选': MARKET,
    '小盘精选': SMALL,
    '合并精选': MARKET + SMALL,
    '原异动与交易风险': ['原:股价异常波动', '原:交易风险提示'],
    '预警后再异动': ['退市预警后春季异动', '退市再提示后异动'],
    '股东风险后延期': ['股份冻结后延期', '股东被迫处置后延期'],
}


def grid(l):
    rules = bank()
    hits = match(l.n, {k: rules[k] for k in ['原:股价异常波动', '普通异动', '股票交易警示',
                                            '原:交易风险提示', '异动复函', '异动并警示', '异动问询复函']})
    a = l.a
    for k, ix in hits.items():
        b, i = l.b[ix], l.i[ix]
        normal = ((b >= 60) & l.before_open[ix] & (a['list_age'][b - 1, i] >= 365)
                  & (a['st_level'][b - 1, i] == 0) & (a['flt_warn'][b - 1, i] == 0))
        if k == '异动并警示':
            rows = ix[normal]
            prev = np.unique(l.key[hits['异动问询复函']])
            t = l.key[rows]
            for days, reps in product([40, 60, 80, 120], [1, 2, 3]):
                n = np.searchsorted(prev, t) - np.searchsorted(prev, t - days)
                yield '两回复后提示', days, reps, rows[n >= reps]
            continue
        rows = ix[normal & (a['ts_valid'][b, i] > 0)]
        b, i = l.b[rows], l.i[rows]
        past = b[:, None] - np.arange(1, 31)
        hist = a['turn_day'][past, i[:, None]]
        busy = hist[:, :5].mean(1)
        turn = a['turn_day'][b, i]
        g = a['g']
        gain = g[b, i] / g[b - 20, i] - 1
        if k == '原:股价异常波动':
            for t, r in product([.08, .10, .12], [.25, .30, .35]):
                yield '异动高换手月涨', t, r, rows[(busy >= t) & (gain > r)]
        if k == '普通异动':
            for t, d in product([.08, .10, .12], [15, 20, 30]):
                yield '普通异动峰值', t, d, rows[(busy >= t) & (turn > hist[:, :d].max(1))]
            gap = a['open_day'][b, i] / a['pre_close'][b - 1, i] - 1
            gain10 = g[b, i] / g[b - 10, i] - 1
            for r, cut in product([.50, .60, .70], [-.03, -.04, -.05]):
                yield '普通异动高位低开', r, cut, rows[(gain10 > r) & (gap < cut)]
        if k == '股票交易警示':
            for t, r in product([.15, .20, .25], [.50, .60, .70]):
                yield '高位交易警示', t, r, rows[(turn >= t) & (gain > r)]
        if k == '原:交易风险提示':
            for t, multiple in product([.08, .10, .12], [3, 4, 5]):
                yield '交易风险换手突增', t, multiple, rows[(busy >= t) & (turn >= multiple * hist[:, :20].mean(1))]
        if k == '异动复函':
            for t, d in product([.10, .15, .20], [1, 2, 3]):
                recent = (a['lb_entry_ok'][past[:, :d], i[:, None]] == 2).any(1)
                yield '异动复函前涨停', t, d, rows[(turn >= t) & recent]


def inference(e):
    x = e['x20'].to_numpy()
    z = e['post'].to_numpy()
    stocks = e['i'].to_numpy()
    month = e['date'].to_numpy().astype('datetime64[M]').astype(int)
    recent = e['date'].to_numpy() >= np.datetime64('2024-01-01')
    # 相邻月份的 20 日收益会重叠；按连续三个月聚类，挪动三种分界取最保守结果。
    blocks = [stocks, *[(month + offset) // 3 for offset in range(3)]]
    p = max(cluster_p(x[recent], g[recent]) for g in blocks)
    active = recent & np.isfinite(z)
    post_p = max(cluster_p(z[active], g[active]) for g in blocks)
    return dict(n=len(x), stocks=len(np.unique(stocks)), x20=med(x), avg=mean(x), neg=mean(x < 0),
                opens=int(np.isfinite(z).sum()), post=med(z), post_avg=mean(z),
                recent_n=int(recent.sum()), recent=med(x[recent]), recent_post=med(z[active]),
                block_p=p, block_post_p=post_p)


def bootstrap(e, rng):
    # 保留簇内所有股票和事件；开盘不可卖计 0，另对可卖事件扣 50bp 双边成本作压力测试。
    x = e['post'].to_numpy()
    v = np.where(np.isfinite(x), -x - .005, 0.)
    out = dict(cost_adjusted=mean(v))
    month = e['date'].to_numpy().astype('datetime64[M]').astype(int)
    for name, key in [('stock', e['i'].to_numpy()), ('quarter', month // 3)]:
        _, group = np.unique(key, return_inverse=True)
        n = np.bincount(group)
        total = np.bincount(group, weights=v)
        draws = []
        for _ in range(40):
            ix = rng.integers(len(n), size=(500, len(n)))
            draws.append(total[ix].sum(1) / n[ix].sum(1))
        out[name + '_lo'], out[name + '_hi'] = np.quantile(np.concatenate(draws), [.025, .975])
    return out


def run(l):
    hits = dict(np.load(DIR / 'audit_hits.npz'))
    thresholds = []
    for name, a, b, ix in grid(l):
        events = l.events(ix)
        for pool in ['all', 's400']:
            e = l.sample(events, pool)
            if len(e):
                thresholds.append(dict(name=name, pool=pool, a=float(a), b=float(b), **inference(e)))
    pl.DataFrame(thresholds, infer_schema_length=None).write_csv(DIR / 'thresholds.csv')
    pooled = {n: np.unique(np.concatenate([hits[k] for k in keys])) for n, keys in GROUPS.items()}
    focus = MARKET + SMALL + ['退市预警后春季异动', '股份冻结后延期', '严重异动并提示', '立案告知书']
    sig = pooled | {k: hits[k] for k in focus}
    rng = np.random.default_rng(2201)
    batches, sensitivity = [], []
    for name, ix in sig.items():
        for gap in [20, 60]:
            ev = l.events(ix, gap)
            for pool in ['all', 's400']:
                e = l.sample(ev, pool)
                if not len(e):
                    continue
                sensitivity.append(dict(name=name, pool=pool, gap=gap, **inference(e), **bootstrap(e, rng)))
                if gap == 20 and name in pooled:
                    batches.append(e.with_columns(pl.lit(name).alias('name'), pl.lit(pool).alias('pool')))
    pl.DataFrame(sensitivity, infer_schema_length=None).write_csv(DIR / 'stability.csv')
    data = pl.concat(batches)
    check = audit(l, data, pooled)
    out = stats(data).join(check, on=['name', 'pool', 'n', 'stocks'], validate='1:1')
    out.drop('x5_right', 'x20_right', 'sell_right', 'parent', 'parent_n', 'parent_x20', 'parent_false',
             'parent_earlier', 'fresh_n', 'fresh_x20').write_csv(DIR / 'portfolios.csv')
    data.write_parquet(DIR / 'portfolio_events.parquet')


if __name__ == '__main__':
    run(Lab())
