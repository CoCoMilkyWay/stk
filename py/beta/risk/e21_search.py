# 只用 2023 年末已走完 20 日的标签发现候选。长搜索按触发词分批落盘。
import argparse
import csv
import time
from pathlib import Path

import numpy as np

from common import CACHE
from titlelab import Lab, match
from wording import DETAIL, bank

WINDOWS = (0, 5, 20, 60, 120, 250)


def history(lab, rows, previous, window):
    """零窗为同一反应日，其余只看严格更早的反应日，与当日其他公告无关。"""
    t = lab.key[rows]
    prior = lab.key[previous]
    at = np.searchsorted(prior, t, side='right' if window == 0 else 'left')
    return (at > 0) & (prior[at - 1] >= t - window)


def states(lab, rows):
    a = lab.a
    b, i = lab.b[rows], lab.i[rows]
    g = a['g']
    close = a['close_day'][b, i]
    trade = a['ts_valid'][b, i] > 0
    # ST 与预警取基准日的持仓口径；不读取次日调整后的状态。
    prev = np.maximum(0, b - 1)
    normal = (a['st_level'][prev, i] == 0) & (b > 0)
    seasoned = a['list_age'][prev, i] >= 365
    turn = a['turn_day'][b, i]
    cap = close * a['ab_shares'][b, i]
    up = trade & (close >= a['lim_up'][prev, i]) & (a['lim_up'][prev, i] > 0)
    down = trade & (close <= a['lim_dn'][prev, i])

    def ret(d):
        return np.where(b >= d, g[b, i] / g[np.maximum(b - d, 0), i] - 1, np.nan)

    r5, r20, r60 = ret(5), ret(20), ret(60)
    month = lab.dates[b].astype('datetime64[M]').astype(int) % 12 + 1
    rev = a['pl_rev_ttm'][prev, i]
    loss = a['pl_np_ttm'][prev, i] < 0
    return {
        '非ST': normal, '老股非ST': seasoned & normal, '存量ST': ~normal & (b > 0),
        '非预警': normal & (a['flt_warn'][prev, i] == 0), '已预警': a['flt_warn'][prev, i] > 0,
        '年报季': (month >= 2) & (month <= 4), '四月': month == 4, '一月': month == 1,
        '小市值': (cap < 30) & (cap > 0), '低价': (close < 3) & trade,
        '中盘以上': cap >= 50, '上市一年内': ~seasoned & (a['list_age'][prev, i] >= 0),
        '涨停': up, '跌停': down, '未涨停': trade & ~up, '停牌中': ~trade,
        '换手10': turn >= .10, '换手20': turn >= .20, '换手30': turn >= .30,
        '低换手': (turn < .02) & trade, '放量未封板': (turn >= .15) & trade & ~up,
        '五日涨20': r5 >= .20, '五日跌15': r5 <= -.15,
        '月涨30': r20 >= .30, '月涨60': r20 >= .60, '月跌20': r20 <= -.20,
        '季涨60': r60 >= .60, '季跌30': r60 <= -.30,
        '月涨30未封板': (r20 >= .30) & trade & ~up, '老股月涨30': normal & seasoned & (r20 >= .30),
        '亏损': loss, '盈利': a['pl_np_ttm'][prev, i] > 0, '小营收': (rev > 0) & (rev < 3),
        '低收亏损': loss & (rev < 3), '负净资产': a['bs_eq'][prev, i] < 0,
        '高负债': a['bs_tl'][prev, i] > .8 * a['bs_ta'][prev, i],
    }


def score(x, b, i, split):
    n = len(x)
    if n < 15 or (x < 0).sum() < .63 * n or (x <= -.04).sum() < n / 2:
        return None
    early = b < split
    if min(early.sum(), (~early).sum()) < 5:
        return None
    lo, hi = np.median(x[early]), np.median(x[~early])
    if max(lo, hi) > -.015 or x.mean() > -.005:
        return None
    stocks = np.unique(i).size
    if stocks < 12 or np.unique(b).size < 10:
        return None
    neg = (x < 0).mean()
    med = np.median(x)
    # 收缩小样本，优先看两段中较弱的一段。只用于安排复核次序。
    rank = (neg - .5) * (-max(lo, hi) - med) * np.sqrt(stocks / (stocks + 50))
    return rank, n, stocks, neg, med, x.mean(), lo, hi


def scan(lab, hits, out, stop):
    end, split = np.searchsorted(lab.dates, np.array(['2024-01-01', '2021-01-01'], 'datetime64[D]'))
    ready = lab.b + 20 < end
    train = {k: ix[ready[ix]] for k, ix in hits.items()}
    train = {k: v for k, v in train.items() if len(v) >= 30}
    names = sorted(train, key=lambda k: (k not in DETAIL, not k.startswith('原:'), len(train[k])))
    pools = ('all', 's400')
    seen, count = set(), 0
    writer = csv.writer(out)
    writer.writerow(['anchor', 'prior', 'days', 'state', 'pool', 'rank', 'n', 'stocks', 'neg', 'x20', 'avg', 'early', 'middle'])
    b, i = lab.b, lab.i
    small = lab.a['s400'][b, i]
    values = {}
    for pool in pools:
        a = lab.a
        j = np.minimum(b + 20, len(lab.dates) - 1)
        values[pool] = a['g'][j, i] / a['g'][b, i] - 1 - a[pool + '_bench'][b, a[pool + '_group'][b, i], 20]

    def check(rows, spec):
        nonlocal count
        if len(rows) < 30:
            return
        count += 1
        ev = lab.events(rows)
        if len(ev) < 30:
            return
        for pool in pools:
            ix = ev if pool == 'all' else ev[small[ev]]
            res = score(values[pool][ix], b[ix], i[ix], split)
            if res is None:
                continue
            key = (pool, lab.key[ix].tobytes())
            if key in seen:
                continue
            seen.add(key)
            writer.writerow([*spec, pool, *res])

    for phase in ('single', 'pair', 'joint'):
        for j, name in enumerate(names):
            rows = train[name]
            cond = states(lab, rows)
            if phase == 'single':
                check(rows, (name, '', 0, ''))
                for state, m in cond.items():
                    check(rows[m], (name, '', 0, state))
            else:
                for prior in names:
                    prev = train[prior]
                    for w in WINDOWS:
                        if not w and prior == name:
                            continue
                        pick = np.flatnonzero(history(lab, rows, prev, w))
                        if len(pick) < 30 or len(pick) == len(rows):
                            continue
                        if phase == 'pair':
                            check(rows[pick], (name, prior, w, ''))
                        else:
                            for state, m in cond.items():
                                keep = m[pick]
                                if 30 <= keep.sum() < len(pick):
                                    check(rows[pick[keep]], (name, prior, w, state))
                    if time.monotonic() >= stop:
                        print('截止', phase, name, prior, count, len(seen))
                        return
            out.flush()
            if j % 20 == 0 or j + 1 == len(names):
                print(time.strftime('%T'), phase, j + 1, '/', len(names), name, count, len(seen), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--seconds', type=int, default=7200)
    parser.add_argument('--out', default='discovery.csv')
    args = parser.parse_args()
    stop = time.monotonic() + args.seconds
    lab = Lab()
    hits = match(lab.n, bank())
    with (Path(CACHE) / args.out).open('x') as f:
        scan(lab, hits, f, stop)
