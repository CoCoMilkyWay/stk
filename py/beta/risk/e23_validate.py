# 训练段按主题去重；冻结后在 2024 年起复核，另看同日近邻、次日开盘后和逐年去一。
import argparse
from collections import defaultdict
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE
from e21_search import history, states
from titlelab import Lab, match, stats
from wording import DETAIL, bank


def select(source):
    train = pl.read_csv(source).fill_null('')
    groups = defaultdict(list)
    for a, p, d, s, pool, rank, n, stocks, neg, x, avg, early, middle in train.iter_rows():
        if x > -.05 or neg < .65 or stocks < 15 or max(early, middle) > -.025:
            continue
        # 同一主题只留训练期排名最高的窗口，防止相邻窗口淹没其余信号。
        kind = '联合' if p and s else '前序' if p else '状态' if s else '标题'
        groups[pool, kind, a].append((rank, (a, p, d, s)))
    chosen = {(a, '', 0, '') for a in bank() if a in DETAIL or a.startswith('原:')}
    for group in groups.values():
        used = set()
        for _, spec in sorted(group, reverse=True):
            _, p, d, s = spec
            theme = p or s
            if theme not in used:
                chosen.add(spec)
                used.add(theme)
            if len(used) == 4:
                break
    return sorted(chosen)


def signal(a, p, d, s):
    return a + (f' + 前{d}日:{p}' if d else f' + 同窗:{p}' if p else '') + (f' + {s}' if s else '')


def samples(lab, hits, specs):
    out = []
    last = None
    for a, p, d, s in sorted(specs):
        rows = hits[a]
        if last != a:
            context = states(lab, rows)
            last = a
        if s:
            rows = rows[context[s]]
        if p:
            rows = rows[history(lab, rows, hits[p], d)]
        ev = lab.events(rows)
        if len(ev) < 50:
            continue
        for pool in ('all', 's400'):
            part = lab.sample(ev, pool)
            if not part.height:
                continue
            out.append(part.with_columns(pl.lit(signal(a, p, d, s)).alias('name'), pl.lit(pool).alias('pool')))
    return pl.concat(out)


def cluster_p(x, group):
    # 对每簇的净跑输票数整体翻转符号；用离散卷积枚举零假设的分布。
    votes = np.bincount(np.unique(group, return_inverse=True)[1], np.where(x < 0, 1, -1))
    if votes.sum() <= 0:
        return 1.
    weights = np.abs(votes[votes != 0]).astype(int)
    probs = np.ones(1)
    for w in weights:
        y = np.zeros(len(probs) + w)
        y[:-w] += probs * .5
        y[w:] += probs * .5
        probs = y
    return float(probs[int((weights.sum() + votes.sum()) / 2):].sum())


def validate(data, lab):
    peers = np.load(f'{CACHE}/peers.npz')
    assert np.array_equal(peers['dates'], lab.dates) and np.array_equal(peers['codes'], lab.a['codes'])
    ref = {p: peers[p] for p in ('all', 's400')}
    records = []
    for (name, pool), e in data.partition_by(['name', 'pool'], as_dict=True).items():
        i, b, x = (e[c].to_numpy() for c in ('i', 'b', 'x20'))
        assert np.isfinite(x).all()
        dates = lab.dates[b + 1]
        years = dates.astype('datetime64[Y]')
        months = dates.astype('datetime64[M]')
        late = dates >= np.datetime64('2024-01-01')
        p = max(cluster_p(x[late], group[late]) for group in (i, months))
        y = ref[pool][b, i]
        y = y[np.isfinite(y)]
        drop_year = [np.median(x[years != yr]) for yr in np.unique(years) if np.any(years != yr)]
        records.append(dict(name=name, pool=pool, p=p, years=len(np.unique(years)),
                            worst_leave_year=max(drop_year, default=None), peer_n=len(y),
                            peer=np.median(y) if len(y) else None, peer_neg=np.mean(y < 0) if len(y) else None))
    # 两市场合并校正，不能在两个结果中挑小的 p 当作只试了一次。
    extra = pl.DataFrame(records).sort('p')
    q = extra['p'].to_numpy() * len(extra) / np.arange(1, len(extra) + 1)
    extra = extra.with_columns(pl.Series('q', np.minimum.accumulate(q[::-1])[::-1]))
    return stats(data).join(extra, on=['pool', 'name']).sort(['pool', 'q', 'x20'])


def report(lab, hits, specs, output):
    data = samples(lab, hits, specs)
    data.write_parquet(f'{output}.parquet')
    summary = validate(data, lab)
    summary.write_csv(f'{output}.csv', float_precision=8)
    print(output, '信号', summary['name'].n_unique(), '事件', len(data))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--source', default='discovery.csv')
    parser.add_argument('--out', default='validation')
    args = parser.parse_args()
    lab = Lab()
    hits = match(lab.n, bank())
    specs = select(Path(CACHE) / args.source)
    print('待复核', len(specs), flush=True)
    report(lab, hits, specs, Path(CACHE) / args.out)
