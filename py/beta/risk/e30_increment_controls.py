# 未挂牌组的同状态匹配。只用条件当日可见特征配对，不按对照股未来的公告或收益剔除。
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE
from e23_validate import cluster_p
from e25_audit import covered, mean, med
from e29_increment import EXTRA, TESTS, context, other_marks
from titlelab import Lab, match
from wording import bank

DIR = Path(CACHE)


def daily_controls(l, flags, other, pool, b):
    a = l.a
    mask = (a[pool][b] & (a['list_age'][b - 1] >= 365) & (a['st_level'][b - 1] == 0)
            & (a['flt_warn'][b - 1] == 0) & (a['ts_valid'][b] > 0) & (a['pre_close'][b] > 0)
            & (flags[b + 1] == 0))
    i = np.flatnonzero(mask)
    for keys, days in other:
        i = i[~covered(keys, i * (len(l.dates) + 1000) + b, 1 - days, 0)]
    states = context(l, np.full_like(i, b), i)
    g = a['g']
    raw = g[b + 20, i] / g[b, i]
    ref = a[pool + '_bench'][b, a[pool + '_group'][b, i]]
    x = raw - 1 - ref[:, 20]
    op, lim = a['open_day'][b + 1, i], a['lim_dn'][b, i]
    tradable = (a['ts_valid'][b + 1, i] > 0) & (op > 0) & (~np.isfinite(lim) | (op > lim))
    post = raw * a['pre_close'][b, i] / np.where(tradable, op, np.nan) - (1 + ref[:, 20]) / (1 + ref[:, 0])
    return {s: (i[m], x[m], post[m]) for s, m in states.items()}


def compare(l, hits, pool, flags, other, data):
    result = []
    stride = len(l.dates) + 1000
    dates = {}
    for (name,), e in data.partition_by(['name'], as_dict=True).items():
        anchor, state = name.split('/')
        keys = l.key[hits[anchor]]
        b, i = e['b'].to_numpy(), e['i'].to_numpy()
        keep = np.ones(len(e), bool)
        for k, days in other:
            keep &= ~covered(k, i * stride + b, 1 - days, 0)
        paired = np.full(len(e), np.nan)
        after = np.full(len(e), np.nan)
        for day in np.unique(b[keep]):
            if day not in dates:
                dates[day] = daily_controls(l, flags, other, pool, day)
            j, x, post = dates[day][state]
            use = ~covered(keys, j * stride + day, 0, 0)
            if use.any():
                paired[b == day] = med(x[use])
                after[b == day] = med(post[use])
        # 开盘有无可卖另列；对照要求同样的量价、挂牌和留池条件。
        x = e['x20'].to_numpy()
        post = e['post'].to_numpy()
        use = keep & np.isfinite(paired)
        delta = x[use] - paired[use]
        op_delta = post[use] - after[use]
        date = l.dates[b + 1]
        recent = date >= np.datetime64('2024-01-01')
        month = date.astype('datetime64[M]').astype(int)
        def pvalue(values, subset):
            return max(cluster_p(values[subset], z[subset]) for z in (i, month))
        result.append(dict(name=name, pool=pool, free_stocks=len(np.unique(i[keep])), free_avg=mean(x[keep]),
                           free_open=med(post[keep]), free_late_n=int((keep & recent).sum()), free_late=med(x[keep & recent]),
                           free_p=pvalue(x, keep & recent), matched=int(use.sum()), inc=med(delta),
                           inc_neg=mean(delta < 0), inc_avg=mean(delta), inc_post=med(op_delta), inc_post_avg=mean(op_delta),
                           inc_p=pvalue(x - paired, use), inc_late=med((x - paired)[use & recent])))
    return result


if __name__ == '__main__':
    lab = Lab()
    table = pl.read_parquet(DIR / 'increment.parquet')
    source = bank() | EXTRA
    anchors = match(lab.n, {k: source[k] for k in set().union(*TESTS.values())})
    marks = other_marks(lab)
    rows = []
    for u in ('all', 's400'):
        active = np.load(DIR / f'{u}_title_flags.npy')
        rows.extend(compare(lab, anchors, u, active, marks[u], table.filter(pl.col('pool') == u)))
    df = pl.read_csv(DIR / 'increment.csv').join(pl.DataFrame(rows, infer_schema_length=None), on=['name', 'pool'])
    for p in ('free_p', 'inc_p'):
        df = df.sort(p)
        q = df[p].to_numpy() * len(df) / np.arange(1, len(df) + 1)
        df = df.with_columns(pl.Series(p[:-1] + 'q', np.minimum.accumulate(q[::-1])[::-1]))
    df.write_csv(DIR / 'increment_controls.csv')
