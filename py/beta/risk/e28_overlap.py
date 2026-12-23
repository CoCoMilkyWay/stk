# 按当前模型的标题挂牌期限回放。这里只做覆盖对照，不能当成当年已知的模型或完整数据条件。
import json
from pathlib import Path

import numpy as np
import polars as pl

import conds
from common import CACHE, ROOT
from e25_audit import mean, med
from titlelab import Lab, first, match

DIR = Path(CACHE)
CORE = ('股价异常波动', '交易风险提示')


def title_marks(l):
    model = json.loads((ROOT / 'output/beta/risk.json').read_text())
    definitions = {c['name']: c for c in conds.parse()}
    pools = {'all': 'all', 'size.low.400.day.eq.nost.sh_main+sz_main+star+chinext.all.nowarn': 's400'}
    active = {pools[p['pool']]: {k: c for k, c in zip(model['conds'], p['conds'])
                                if c['tier'] >= 0 and k in definitions} for p in model['pools'] if p['pool'] in pools}
    assert set(active) == set(pools.values())
    keys = set().union(*active.values())
    hits = match(l.n, {k: (definitions[k]['any'], definitions[k]['none']) for k in keys})
    # 事件 d 的日龄从 d 之后首个交易日起算，反应日之前不可用。
    start = {}
    for k, ix in hits.items():
        rows = ix[first(l.day[ix], min(definitions[k]['hold'], 20))]
        start[k] = rows
    for pool, rules in active.items():
        bits = np.zeros_like(l.a['all'], np.uint8)
        for k, c in rules.items():
            rows = start[k]
            d = l.n['d'].gather(pl.Series(rows)).to_numpy()
            ends = np.searchsorted(l.dates, d, 'right') + c['release']
            begin = l.b[rows] + 1 + (~l.before_open[rows]).astype(int)
            # 差分按股票行段累加，重复信号自动续期。
            valid = (begin < len(bits)) & (begin < ends)
            i = l.i[rows[valid]]
            grid = np.zeros((len(bits) + 1, bits.shape[1]), np.int16)
            np.add.at(grid, (begin[valid], i), 1)
            np.add.at(grid, (np.minimum(len(bits), ends[valid]), i), -1)
            mask = grid[:-1].cumsum(0, dtype=np.int16) > 0
            bits[mask] |= (1 if k in CORE else 2) | (4 if c['tier'] == 2 else 0)
        yield pool, bits


def overlap(l, pool, bits, data):
    a = l.a
    result = []
    for (name,), e in data.filter(pl.col('pool') == pool).partition_by(['name'], as_dict=True).items():
        b, i = e['b'].to_numpy(), e['i'].to_numpy()
        x, y = e['x20'].to_numpy(), e['post'].to_numpy()
        before, now = bits[b, i], bits[b + 1, i]
        # T+1 留池只是诊断，不倒推到事件当日作选样条件。
        for tag, use in [('全部', np.ones(len(e), bool)), ('前日无标题牌', before == 0),
                         ('无异动交易牌', (now & 1) == 0), ('无中强标题牌', (now & 3) == 0),
                         ('无强标题牌', (now & 4) == 0), ('反应日仍在池', a[pool][b + 1, i]),
                         ('反应日出池', ~a[pool][b + 1, i])]:
            result.append(dict(name=name, pool=pool, cohort=tag, n=int(use.sum()), total=len(e),
                               x20=med(x[use]), neg=mean(x[use] < 0), avg=mean(x[use]),
                               post=med(y[use]), post_avg=mean(y[use]), opens=int(np.isfinite(y[use]).sum())))
    return result


if __name__ == '__main__':
    lab = Lab()
    frame = pl.concat([pl.read_parquet(DIR / f'{p}_events.parquet') for p in ['audit', 'portfolio']])
    output = []
    for market, flags in title_marks(lab):
        np.save(DIR / f'{market}_title_flags.npy', flags)
        output.extend(overlap(lab, market, flags, frame))
        print(market, '池内有标题牌', (flags[lab.a[market]] != 0).mean(), flush=True)
    pl.DataFrame(output, infer_schema_length=None).write_csv(DIR / 'overlap.csv')
