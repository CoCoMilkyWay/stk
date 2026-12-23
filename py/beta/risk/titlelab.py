# 同一套事件同时评全市场和小盘400；不按命中股的未来状态选样本。
import numpy as np
import polars as pl

import conds
from e20_market import DATA, TITLES


def match(n, rules):
    """单遍扫词，按行号交并差，语法同 Keys.hpp。"""
    words = sorted({w for pair in rules.values() for keys in pair for alt in conds.alts(keys) for w in alt})
    hits = (n.select(pl.col('title').str.extract_many(words, overlapping=True).alias('w'))
            .with_row_index().explode('w', empty_as_null=False).drop_nulls()
            .group_by('w').agg(pl.col('index').unique().sort()))
    index = {w: rows.to_numpy() for w, rows in zip(hits['w'], hits['index'])}
    empty = np.empty(0, np.uint32)

    def ids(keys):
        parts = []
        for alt in conds.alts(keys):
            rows, *rest = sorted((index.get(w, empty) for w in alt), key=len)
            for other in rest:
                if not len(rows):
                    break
                pos = np.searchsorted(other, rows)
                rows = rows[other[np.minimum(pos, len(other) - 1)] == rows]
            parts.append(rows)
        if len(parts) < 2:
            return parts[0] if parts else empty
        return np.unique(np.concatenate(parts))

    return {name: np.setdiff1d(ids(a), ids(z), assume_unique=True) for name, (a, z) in rules.items()}


def first(key, gap=20):
    """同股以首篇为锚，不因中间又发一篇而延后下一次起算。"""
    keep = np.ones(len(key), bool)
    last = -gap - 1
    for j in np.flatnonzero(np.diff(key) <= gap) + 1:
        if keep[j - 1]:
            last = key[j - 1]
        keep[j] = key[j] - last > gap
    return keep


class Lab:
    def __init__(self):
        self.a = dict(np.load(DATA))
        self.dates = self.a['dates']
        self.n = pl.read_parquet(TITLES)
        self.i, self.b, day = (self.n[c].to_numpy() for c in ('i', 'b', 'day'))
        minute = self.n['minute'].to_numpy()
        self.before_open = (minute < 555) | (minute >= 900) | (self.dates[day.clip(max=len(self.dates) - 1)] != self.n['d'].to_numpy())
        self.key = self.i.astype('i8') * (len(self.dates) + 1000) + self.b
        self.day = self.key - self.b + day
        assert (np.diff(self.key) >= 0).all() and (np.diff(self.day) >= 0).all()
        self.valid = (self.b + 20 < len(self.dates)) & (self.a['pre_close'][self.b, self.i] > 0)

    def events(self, ix, gap=20):
        rows = ix[first(self.day[ix], gap)]
        return rows[self.valid[rows]]

    def sample(self, ix, pool):
        a = self.a
        if pool != 'all':
            ix = ix[a[pool][self.b[ix], self.i[ix]]]
        b, i = self.b[ix], self.i[ix]
        group = a[pool + '_group'][b, i]
        bench = a[pool + '_bench'][b, group]
        g = a['g']
        pre, limit = a['pre_close'][b, i], a['lim_dn'][b, i]
        op, high = a['open_day'][b + 1, i], a['high_day'][b + 1, i]
        live = (a['ts_valid'][b + 1, i] > 0) & (op > 0)
        sell = live & (~np.isfinite(limit) | (high > limit))
        opened = self.before_open[ix] & live & (~np.isfinite(limit) | (op > limit))
        end = g[b + 20, i] / g[b, i] - 1
        # 开盘可卖后才计剩余超额；不把已跳空的损失计入可回避部分。
        remain = ((1 + end) * pre / np.where(opened, op, np.nan) -
                  (1 + bench[:, 20]) / (1 + bench[:, 0]))
        return pl.DataFrame(dict(row=ix, i=i, b=b, date=self.dates[b + 1], end=self.dates[b + 20],
                                 normal=a['st_level'][np.maximum(b - 1, 0), i] == 0, sell=sell, opened=opened,
                                 post=remain, x1=g[b + 1, i] / g[b, i] - 1 - bench[:, 1],
                                 x5=g[b + 5, i] / g[b, i] - 1 - bench[:, 5], x20=end - bench[:, 20]
                                 )).with_columns(pl.col(pl.Float32).fill_nan(None))


def stats(e):
    x = pl.col('x20')
    year = pl.col('date').dt.year()
    end = pl.col('end').dt.year()
    early, middle, late = end < 2021, (year >= 2021) & (end < 2024), year >= 2024
    post = pl.col('post')
    return e.group_by(['name', 'pool']).agg(
        x.count().alias('n'), pl.col('i').n_unique().alias('stocks'), pl.col('date').n_unique().alias('days'),
        pl.col('x1').median(), pl.col('x5').median(), x.median(), x.mean().alias('avg'),
        (x < 0).mean().alias('neg'), (x <= -0.10).mean().alias('loss10'),
        (x >= 0).filter(pl.col('normal')).mean().alias('false_normal'),
        x.filter(pl.col('normal')).count().alias('normal_n'), pl.col('sell').mean(),
        post.count().alias('opens'), post.median(), post.mean().alias('post_avg'),
        (post < 0).mean().alias('post_neg'),
        *[v for key, m in [('early', early), ('middle', middle), ('late', late)] for v in
          (x.filter(m).count().alias(key + '_n'), x.filter(m).median().alias(key),
           (x < 0).filter(m).mean().alias(key + '_neg'), post.filter(m).median().alias(key + '_post'))])


def evaluate(lab, rules, prefix, gap=20):
    samples = []
    for name, ix in rules.items():
        events = lab.events(ix, gap)
        if len(events) < 50:
            continue
        for pool in ('all', 's400'):
            samples.append(lab.sample(events, pool).with_columns(pl.lit(name).alias('name'), pl.lit(pool).alias('pool')))
    data = pl.concat(samples)
    assert not data['x20'].null_count()
    result = stats(data).sort(['pool', 'x20'])
    data.write_parquet(f'{prefix}.parquet')
    result.write_csv(f'{prefix}.csv', float_precision=6)
    return result
