# 固定盯持有人的可回避部分和挂牌后的存量暴露，前者不以之后是否留池选样。
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE
from e25_audit import mean, med
from e27_robustness import MARKET, SMALL
from e29_increment import other_marks
from titlelab import Lab, first

DIR = Path(CACHE)
HORIZONS = [1, 2, 3, 5, 10, 15, 20, 30, 40, 60, 90, 120, 180, 250]
EXTRA = ['减持初次计划/换手新高', '大股东预披露/换手新高20', '股东减持/连续放量新高', '股东减持/换手新高']


def cohorts(l):
    a = pl.read_parquet(DIR / 'audit_events.parquet').filter(pl.col('name').is_in(MARKET + SMALL))
    p = pl.read_parquet(DIR / 'portfolio_events.parquet')
    inc = pl.read_parquet(DIR / 'increment.parquet').filter(pl.col('name').is_in(EXTRA))
    other = other_marks(l)
    for pool in ('all', 's400'):
        e = inc.filter(pl.col('pool') == pool)
        keys = l.key[e['row'].to_numpy()]
        keep = np.ones(len(e), bool)
        for k, days in other[pool]:
            keep &= np.searchsorted(k, keys, 'right') == np.searchsorted(k, keys + 1 - days)
        e = e.filter(keep)
        union = e.unique('row').sort('row')
        union = union.filter(first(l.day[union['row'].to_numpy()])).with_columns(pl.lit('增量减持并集').alias('name'))
        all_rows = pl.concat([pl.concat([a, p]).filter(pl.col('pool') == pool), e, union])
        for (name,), group in all_rows.partition_by('name', as_dict=True).items():
            yield pool, name, group


def longer(l, pool):
    a = l.a
    g = a['g']
    bench = np.full((len(g), 6, HORIZONS[-1] + 1), np.nan, np.float32)
    bench[:, :, :21] = a[pool + '_bench']
    for b in range(len(g) - 30):
        ix = np.flatnonzero(a[pool][b])
        if not len(ix):
            continue
        group = a[pool + '_group'][b, ix]
        h = np.array([d for d in HORIZONS if d > 20 and b + d < len(g)])
        ret = g[(b + h)[:, None], ix] / g[b, ix] - 1
        for k in range(6):
            part = ret if k == 5 else ret[:, group == k]
            if part.shape[1]:
                bench[b, k, h] = np.median(part, axis=1)
    return bench


def window(l, pool, name, e, bench):
    a = l.a
    b, i = e['b'].to_numpy(), e['i'].to_numpy()
    v = a[pool + '_group'][b, i]
    g = a['g']
    op = np.where(e['opened'].to_numpy(), a['open_day'][b + 1, i], np.nan)
    prior = 0
    for d in HORIZONS:
        valid = b + d < len(g)
        if not valid.any():
            break
        x, y = b[valid], i[valid]
        ref = bench[x, v[valid]]
        total = g[x + d, y] / g[x, y]
        post = total * a['pre_close'][x, y] / op[valid] - (1 + ref[:, d]) / (1 + ref[:, 0])
        xret = total - 1 - ref[:, d]
        # 首段从反应日开盘起，其余段在上个期限收盘重置成本。
        leg = post if not prior else g[x + d, y] / g[x + prior, y] - (1 + ref[:, d]) / (1 + ref[:, prior])
        recent = l.dates[x + 1] >= np.datetime64('2024-01-01')
        yield dict(name=name, pool=pool, day=d, n=len(x), stocks=len(np.unique(y)), x=med(xret), neg=mean(xret < 0),
                   post=med(post), post_avg=mean(post), recent_post=med(post[recent]), recent_post_avg=mean(post[recent]),
                   since=prior, leg=med(leg), leg_avg=mean(leg), late_leg=med(leg[recent]), late_leg_avg=mean(leg[recent]),
                   still=mean(a[pool][x + d, y]))
        prior = d


def active(l, pool, name, e):
    # 从首次事件起计时；重叠挂牌按离最近事件的间距归档，每个股日只能进入一档。
    a = l.a
    b, i = e['b'].to_numpy(), e['i'].to_numpy()
    stride = len(l.dates) + 1000
    key = np.unique(i * stride + b)
    g = a['g']
    prior = 0
    for d in [5, 10, 20, 40, 60, 120, 250]:
        days = np.arange(prior, d)
        ix = key[:, None] + days
        ix = ix[ix < np.r_[key[1:], key[-1] + 251][:, None]]
        y, x = np.divmod(ix, stride)
        good = x + 20 < len(g)
        y, x = y[good], x[good]
        take = a[pool][x + 1, y]
        x, y = x[take], y[take]
        if len(x):
            v = a[pool + '_group'][x, y]
            bench = a[pool + '_bench'][x, v]
            op = a['open_day'][x + 1, y]
            lim = a['lim_dn'][x, y]
            opened = (op > 0) & (a['ts_valid'][x + 1, y] > 0) & (~np.isfinite(lim) | (op > lim))
            fwd = g[x + 20, y] / g[x, y] * a['pre_close'][x, y] / np.where(opened, op, np.nan)
            fwd -= (1 + bench[:, 20]) / (1 + bench[:, 0])
            recent = l.dates[x + 1] >= np.datetime64('2024-01-01')
            yield dict(name=name, pool=pool, start=prior + 1, end=d, rows=len(x), open_rate=mean(opened),
                       post20=med(fwd), post20_avg=mean(fwd), post20_late_avg=mean(fwd[recent]))
        prior = d


if __name__ == '__main__':
    lab = Lab()
    profiles, marks = [], []
    last = None
    for market, title, part in cohorts(lab):
        if market != last:
            print(market, flush=True)
            ref = longer(lab, market)
            last = market
        profiles.extend(window(lab, market, title, part, ref))
        marks.extend(active(lab, market, title, part))
    pl.DataFrame(profiles, infer_schema_length=None).write_csv(DIR / 'profile.csv')
    pl.DataFrame(marks, infer_schema_length=None).write_csv(DIR / 'active.csv')
