# 同状态对照：若去掉公告要求，剩下的量价状态本身有多强？
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE
from e23_validate import cluster_p
from e24_candidates import RULES, conditions
from e25_audit import covered, mean, med
from titlelab import Lab, first, match
from wording import bank

DIR = Path(CACHE)


def state_rows(l):
    a = l.a
    names = {s for _, _, _, s, *_ in RULES if s}
    masks = {s: np.zeros_like(a['all']) for s in names}
    for start in range(1, len(l.dates) - 20, 16):
        stop = min(start + 16, len(l.dates) - 20)
        b, i = np.nonzero(a['pre_close'][start:stop] > 0)
        b += start
        ctx = conditions(l, b, i)
        for s in names:
            masks[s][b, i] = ctx[s]
    return masks


def compare(l, data, masks, anchors):
    a = l.a
    g = a['g']
    stride = len(g) + 1000
    groups = data.partition_by(['name', 'pool'], as_dict=True)
    results = []
    for pool in ['all', 's400']:
        agg = {}
        for name, anchor, parent, state, prior, d, count in RULES:
            if (name, pool) not in groups or not state:
                continue
            # 状态独立成事件：同股信号第一次出现后 20 天不重计，不受是否发公告影响。
            if state not in agg:
                i, b = np.nonzero((masks[state] & a[pool]).T)
                keep = first(i * stride + b)
                b, i = b[keep], i[keep]
                raw = g[b + 20, i] / g[b, i] - 1
                agg[state] = raw - a[pool + '_bench'][b, a[pool + '_group'][b, i], 20]
            base = agg[state]
            e = groups[name, pool]
            ix = e['row'].to_numpy()
            b, i = l.b[ix], l.i[ix]
            observed = e['x20'].to_numpy()
            assert masks[state][b, i].all()
            ref = np.full(len(e), np.nan)
            ref_open = np.full(len(e), np.nan)
            peers = np.zeros(len(e), np.int32)
            keys = l.key[anchors[anchor]]
            for day in np.unique(b):
                rows = np.flatnonzero(b == day)
                y = np.flatnonzero(masks[state][day] & a[pool][day])
                # 同一反应日、相同状态但没有触发标题。不可用事件的未来结果选择对照。
                y = y[~covered(keys, y * stride + day, 0, 0)]
                peers[rows] = len(y)
                if not len(y):
                    continue
                raw = g[day + 20, y] / g[day, y]
                bench = a[pool + '_bench'][day, a[pool + '_group'][day, y]]
                ref[rows] = np.median(raw - 1 - bench[:, 20])
                op = a['open_day'][day + 1, y]
                limit = a['lim_dn'][day, y]
                good = (a['ts_valid'][day + 1, y] > 0) & (op > 0) & (~np.isfinite(limit) | (op > limit))
                if good.any():
                    post = raw * a['pre_close'][day, y] / np.where(good, op, np.nan)
                    ref_open[rows] = med(post - (1 + bench[:, 20]) / (1 + bench[:, 0]))
            residual = observed - ref
            post = e['post'].to_numpy() - ref_open
            fit = np.isfinite(residual)
            late = fit & (l.dates[b + 1] >= np.datetime64('2024-01-01'))
            p = max(cluster_p(residual[late], z[late]) for z in [i, l.dates[b + 1].astype('datetime64[M]')])
            results.append(dict(name=name, pool=pool, state=state, state_n=len(base), state20=med(base),
                                state_neg=mean(base < 0), matched=int(fit.sum()), typical_peers=med(peers[fit]),
                                increment=med(residual), inc_avg=mean(residual), inc_neg=mean(residual[fit] < 0),
                                inc_open=med(post), inc_open_avg=mean(post), matched_late=int(late.sum()),
                                inc_late=med(residual[late]), inc_p=p))
    out = pl.DataFrame(results, infer_schema_length=None).sort('inc_p')
    q = out['inc_p'].to_numpy() * len(out) / np.arange(1, len(out) + 1)
    return out.with_columns(pl.Series('inc_q', np.minimum.accumulate(q[::-1])[::-1]))


if __name__ == '__main__':
    lab = Lab()
    raw = pl.read_parquet(DIR / 'audit_events.parquet')
    rules = bank()
    required = {a for _, a, *_ in RULES}
    hits = match(lab.n, {k: rules[k] for k in required})
    states = state_rows(lab)
    stats = compare(lab, raw, states, hits)
    stats.write_csv(DIR / 'controls.csv')
    print('完成同状态对照', len(stats))
