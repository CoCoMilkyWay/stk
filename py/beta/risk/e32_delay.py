# 日时刻不全的压力测试。原信号、原池、原分档、原 T+20 终点不变，只把卖出推迟。
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE
from e25_audit import mean, med
from e31_profile import cohorts
from titlelab import Lab

DIR = Path(CACHE)


def forward(l, b, i, d):
    a = l.a
    op = a['open_day'][b + d, i]
    lim = a['lim_dn'][b + d - 1, i]
    live = (a['ts_valid'][b + d, i] > 0) & (op > 0)
    sell = live & (~np.isfinite(lim) | (op > lim))
    g = a['g']
    return g[b + 20, i] / g[b + d - 1, i] * a['pre_close'][b + d - 1, i] / np.where(live, op, np.nan) - 1, sell


def profile(l, pool, samples):
    a = l.a
    selected = np.zeros((len(l.dates), 6), bool)
    for _, e in samples:
        b, i = e['b'].to_numpy(), e['i'].to_numpy()
        selected[b, a[pool + '_group'][b, i]] = True
    for delay in [1, 2, 3, 5, 10]:
        # 直接比较开盘至固定终点的收益，不用两条累计中位曲线作商。
        ref = np.full(selected.shape, np.nan)
        for day in np.flatnonzero(selected.any(1)):
            ix = np.flatnonzero(a[pool][day])
            group = a[pool + '_group'][day, ix]
            x, _ = forward(l, day, ix, delay)
            for k in np.flatnonzero(selected[day]):
                ref[day, k] = med(x if k == 5 else x[group == k])
        for name, e in samples:
            b, i = e['b'].to_numpy(), e['i'].to_numpy()
            absolute, sell = forward(l, b, i, delay)
            diff = absolute - ref[b, a[pool + '_group'][b, i]]
            ok = sell & np.isfinite(diff)
            late = l.dates[b + 1] >= np.datetime64('2024-01-01')
            # 平均回避幅度以延迟当日持仓市值为分母。开盘卖不出不假设补卖。
            avoid = np.where(ok, -diff - .005, 0)
            yield dict(pool=pool, name=name, day=delay, n=len(e), opens=int(ok.sum()),
                       absolute=med(absolute[ok]), absolute_avg=mean(absolute[ok]),
                       absolute_down=mean(absolute[ok] < 0), post=med(diff[ok]), post_avg=mean(diff[ok]),
                       post_neg=mean(diff[ok] < 0), avoid=mean(avoid), avoid_late=mean(avoid[late]))


def run(l):
    samples = list(cohorts(l))
    result = []
    for pool in ['all', 's400']:
        chosen = [(k, e) for u, k, e in samples if pool == u]
        result.extend(profile(l, pool, chosen))
        print(pool, len(chosen), flush=True)
    pl.DataFrame(result, infer_schema_length=None).write_csv(DIR / 'delay.csv')


if __name__ == '__main__':
    run(Lab())
