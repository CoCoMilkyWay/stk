# 同一批异动标题上的覆盖取舍：所有分层均先按联合条件触发，再按股去重。
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE
from e25_audit import crash_starts, covered, exposure, mean, med
from e27_robustness import MARKET, SMALL, bootstrap, inference
from titlelab import Lab

DIR = Path(CACHE)


def bands(l, hits):
    def union(names):
        return np.unique(np.concatenate([hits[k] for k in names]))

    broad = union(['原:交易风险提示', '原:股价异常波动'])
    b, i = l.b[broad], l.i[broad]
    a = l.a
    fresh = broad[(b >= 60) & (a['st_level'][b - 1, i] == 0)
                  & (a['flt_warn'][b - 1, i] == 0) & (a['list_age'][b - 1, i] >= 365)]
    return {
        '原宽词': broad,
        '原宽词仅普通老股': fresh,
        '全市场精选': union(MARKET),
        '小盘精选': union(SMALL),
        '两组并集': union(MARKET + SMALL),
        '候选扩围': union(MARKET + SMALL + ['普通异动高换手', '普通异动四板', '交易风险高换手',
                                             '异动复函创新高', '多板后异动问询']),
    }


def book(l, pool, rows, ci, cs, before, rng):
    a = l.a
    stride = len(l.dates) + 1000
    member = a[pool]
    crash = (ci * stride + cs)[member[cs - 1, ci]]
    base = before[:-20][member[:-20]].mean()
    for name, ix in rows.items():
        events = l.events(ix)
        e = l.sample(events, pool)
        if not len(e):
            continue
        b, i = e['b'].to_numpy(), e['i'].to_numpy()
        x = e['x20'].to_numpy()
        established = (a['st_level'][b - 1, i] == 0) & (a['flt_warn'][b - 1, i] == 0)
        late = l.dates[b + 1] >= np.datetime64('2024-01-01')
        # 严格口径：事件基准日、暴跌起点前一日都在池内，且事件有完整 20 日标签。
        key = i * stride + b
        lead = covered(key, crash, -60, -2)
        sync = covered(key, crash, -1, -1) & ~lead
        during = covered(key, crash, 0, 4) & ~lead & ~sync
        if name.startswith('原宽词'):
            perf = inference(e)
            cost = np.where(np.isfinite(e['post'].to_numpy()), -e['post'].to_numpy() - .005, 0)
            perf['cost_adjusted'] = mean(cost)
        else:
            perf = inference(e) | bootstrap(e, rng)
        yield dict(pool=pool, name=name, **perf, clean_n=int(established.sum()),
                   clean_false=mean(x[established] >= 0), false_count=int((x >= 0).sum()),
                   late_false=mean(x[late] >= 0), hits=int(before[b, i].sum()), crash=mean(before[b, i]),
                   lift=mean(before[b, i]) / base, total=len(crash), warn=int(lead.sum()),
                   sync=int(sync.sum()), during=int(during.sum()), recall=mean(lead),
                   marked10=exposure(l, b, i, pool, 10) / member.sum(),
                   marked20=exposure(l, b, i, pool, 20) / member.sum())


def ablate(l, pool, names, hits):
    keys = {k: np.unique(l.key[hits[k]]) for k in names}
    for name in names:
        other = np.unique(np.concatenate([v for k, v in keys.items() if k != name]))
        ix = hits[name]
        standalone = ~covered(other, l.key[ix], -20, 0)
        ev = l.events(ix[standalone])
        e = l.sample(ev, pool)
        if not len(e):
            continue
        yield dict(pool=pool, name=name, **inference(e), false_count=int((e['x20'] >= 0).sum()))


if __name__ == '__main__':
    lab = Lab()
    sig = dict(np.load(DIR / 'audit_hits.npz'))
    choices = bands(lab, sig)
    crashes = crash_starts(lab.a)
    out, marginal = [], []
    random = np.random.default_rng(2350)
    for u, group in [('all', MARKET), ('s400', SMALL)]:
        out.extend(book(lab, u, choices, *crashes, random))
        marginal.extend(ablate(lab, u, group, sig))
    pl.DataFrame(out, infer_schema_length=None).write_csv(DIR / 'frontier.csv')
    pl.DataFrame(marginal, infer_schema_length=None).write_csv(DIR / 'standalone.csv')
