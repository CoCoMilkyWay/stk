# 候选复核：暴跌按全 A 起跌日识别，预警 / 同步 / 跌中分开；执行只看当时已经公开的事件。
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE
from e24_candidates import RULES
from titlelab import Lab, first

DIR = Path(CACHE)


def crash_starts(a):
    g = a['g']
    sealed = ((a['cs_valid'] > 0) & (a['ts_valid'] != 0) & (a['close_day'] > 0)
              & (a['lb_entry_ok'] == 1))
    start = np.zeros_like(sealed)
    start[1:-1] = sealed[1:-1] & sealed[2:]
    for b in range(len(g) - 5):
        ret = g[b + 5] / g[b] - 1
        start[b + 1] |= ret - np.median(ret[a['all'][b]]) <= -.20
    start[1:] &= a['all'][:-1]
    i, s = np.nonzero(start.T)
    keep = first(i * (len(g) + 1000) + s)
    i, s = i[keep], s[keep]
    before = np.zeros_like(start)
    for k in range(1, 21):
        use = s >= k
        before[s[use] - k, i[use]] = True
    return i, s, before


def covered(keys, target, lo, hi):
    return np.searchsorted(keys, target + hi, side='right') > np.searchsorted(keys, target + lo)


def med(x):
    good = x[np.isfinite(x)]
    return float(np.median(good)) if len(good) else None


def mean(x):
    good = x[np.isfinite(x)]
    return float(good.mean()) if len(good) else None


def exposure(l, b, i, pool, days):
    rows = b[:, None] + np.arange(1, days + 1)
    return len(np.unique((rows * len(l.a['codes']) + i[:, None])[l.a[pool][rows, i[:, None]]]))


def event_path(l, pool, b, i):
    a = l.a
    g = a['g']
    benchmark = a[pool + '_bench'][b, a[pool + '_group'][b, i]]
    op = a['open_day'][b + 1, i]
    limit = a['lim_dn'][b, i]
    live = (a['ts_valid'][b + 1, i] > 0) & (op > 0)
    opened = live & (~np.isfinite(limit) | (op > limit))
    gap = np.where(opened, op, np.nan) / a['pre_close'][b, i]
    path = {}
    for d in [5, 10, 20]:
        gross = g[b + d, i] / g[b, i]
        x = gross - 1 - benchmark[:, d]
        post = gross / gap - (1 + benchmark[:, d]) / (1 + benchmark[:, 0])
        path[f'x{d}'] = med(x)
        path[f'open{d}'] = med(post)
        path[f'open{d}_avg'] = mean(post)
        if d < 20:
            after = g[b + 20, i] / g[b + d, i] - (1 + benchmark[:, 20]) / (1 + benchmark[:, d])
            path[f'after{d}'] = med(after)
            path[f'after{d}_avg'] = mean(after)
        else:
            # 次日开盘相对继续持有的回避收益，开盘不能卖记 0，不假设能绕过跌停。
            path['open_avoid'] = mean(np.where(opened, -post * gap, 0))
    return path


def audit(l, events, sig):
    ci, cs, before = crash_starts(l.a)
    stride = len(l.dates) + 1000
    groups = events.partition_by(['name', 'pool'], as_dict=True)
    rules = {n: p for n, _, p, *_ in RULES}
    rows = []
    for pool in ['all', 's400']:
        members = l.a[pool]
        base = before[:-20][members[:-20]].mean()
        target = (ci * stride + cs)[members[cs - 1, ci]]
        print(pool, '暴跌', len(target), '基率', base, flush=True)
        for name, ix in sig.items():
            if (name, pool) not in groups:
                continue
            e = groups[name, pool]
            b, i = e['b'].to_numpy(), e['i'].to_numpy()
            x = e['x20'].to_numpy()
            keys = i * stride + b
            assert (np.diff(keys) >= 0).all()
            # 暴跌起点按池筛；预警公告可能在入池之前。召回不以事后是否有完整 T+20 选样。
            raw = ix[first(l.day[ix])]
            chain = l.key[raw[l.a['pre_close'][l.b[raw], l.i[raw]] > 0]]
            warn = covered(chain, target, -60, -2)
            sync = covered(chain, target, -1, -1)
            inside = covered(chain, target, 0, 4)
            parent = rules.get(name, name)
            parent_events = groups.get((parent, pool))
            if parent_events is None:
                parent_x = np.array([])
            else:
                parent_x = parent_events['x20'].to_numpy()
            earlier = covered(l.key[sig[parent]], keys, -20, -1)
            cold = ~covered(l.key[ix], keys, -60, -1)
            clean = (l.a['st_level'][b - 1, i] == 0) & (l.a['flt_warn'][b - 1, i] == 0) & (b > 0)
            years = l.dates[b + 1].astype('datetime64[Y]').astype(int) + 1970
            open_ok = e['opened'].to_numpy()
            rows.append(dict(name=name, pool=pool, n=len(e), stocks=len(np.unique(i)),
                             max_stock=np.bincount(i).max() / len(e), max_year=np.bincount(years).max() / len(e),
                             clean_n=int(clean.sum()), clean_x20=med(x[clean]), clean_false=mean(x[clean] >= 0),
                             cold_n=int(cold.sum()), cold_x20=med(x[cold]), cold_neg=mean(x[cold] < 0),
                             parent=parent, parent_n=len(parent_x), parent_x20=med(parent_x),
                             parent_false=mean(parent_x >= 0), parent_earlier=mean(earlier),
                             fresh_n=int((~earlier).sum()), fresh_x20=med(x[~earlier]),
                             crash=mean(before[b, i]), lift=mean(before[b, i]) / base,
                             starts=len(target), warn=int(warn.sum()), sync=int(sync.sum()), inside=int(inside.sum()),
                             recall=mean(warn), unique_recall=mean(warn | sync | inside),
                             marked20=exposure(l, b, i, pool, 20) / members.sum(),
                             sell=mean(e['sell'].to_numpy()), open_rate=mean(open_ok),
                             **event_path(l, pool, b, i)))
    return pl.DataFrame(rows, infer_schema_length=None)


if __name__ == '__main__':
    lab = Lab()
    data = pl.read_parquet(DIR / 'audit_events.parquet')
    hits = dict(np.load(DIR / 'audit_hits.npz'))
    table = audit(lab, data, hits)
    summary = pl.read_csv(DIR / 'audit.csv')
    keys = ['name', 'pool', 'n', 'stocks']
    joined = summary.join(table, on=keys, validate='1:1')
    assert len(joined) == len(summary)
    for x, y in [('post', 'open20'), ('x20', 'x20_right'), ('sell', 'sell_right')]:
        np.testing.assert_allclose(joined[x].to_numpy(), joined[y].to_numpy(), atol=1e-6, equal_nan=True)
    joined.drop('x20_right', 'x5_right', 'sell_right').write_csv(DIR / 'review.csv')
