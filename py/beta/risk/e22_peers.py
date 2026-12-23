# 额外对照：同日、同 ST 状态、相似量价的近邻，不把高换手本身的回落都归给标题。
from concurrent.futures import ThreadPoolExecutor

import numpy as np

from common import CACHE
from titlelab import Lab


def features(a, b, ix):
    p = b - 1
    age = a['list_age'][p, ix]
    close = a['close_day'][b, ix]
    up, down = a['lim_up'][p, ix], a['lim_dn'][p, ix]
    g = a['g']
    main = a['board'][p, ix] <= 2
    turn = a['turn_day'][b, ix]

    def change(k):
        return np.log(g[b, ix] / g[max(b - k, 0), ix])

    return np.column_stack([
        np.log1p(np.maximum(0, close * a['ab_shares'][b, ix])),
        np.log1p(np.maximum(0, close)), np.log1p(np.maximum(0, turn) * 100) * 1.5,
        change(1) / .04, change(5) / .1, change(20) / .2, change(60) / .35,
        (close >= up) * 2, (close <= down) * 2, (age < 250) * 2,
        main, a['flt_warn'][p, ix] > .5, a['pl_np_ttm'][p, ix] < 0
    ]).astype('f4')


def compare(lab, workers=6):
    a = lab.a
    g = a['g']
    wanted = np.zeros_like(a['all'])
    wanted[lab.b, lab.i] = True
    result = {pool: np.full_like(g, np.nan) for pool in ('all', 's400')}

    def one(b):
        for pool, target in result.items():
            for st in ([False, True] if pool == 'all' else [False]):
                ix = np.flatnonzero(a[pool][b] & ((a['st_level'][b - 1] != 0) == st) & (a['ts_valid'][b] > 0))
                k = 12 if pool == 'all' else 6
                if len(ix) <= k:
                    continue
                z = features(a, b, ix)
                valid = np.isfinite(z).all(axis=1)
                candidates = np.flatnonzero(wanted[b, ix] & valid)
                ret = g[b + 20, ix] / g[b, ix] - 1
                # 同一股票不能成为自己的对照。相距太远（如连续一字板）宁缺不配。
                for j in range(0, len(candidates), 64):
                    batch = candidates[j:j + 64]
                    d = np.zeros((len(batch), len(ix)), np.float32)
                    for v in z.T:
                        d += (v[batch, None] - v) ** 2
                    d[np.arange(len(batch)), batch] = np.inf
                    d[:, ~valid] = np.inf
                    sel = np.argpartition(d, k - 1, axis=1)[:, :k]
                    good = np.take_along_axis(d, sel, axis=1).max(axis=1) <= 16
                    target[b, ix[batch[good]]] = ret[batch[good]] - np.median(ret[sel[good]], axis=1)

    with ThreadPoolExecutor(workers) as ex:
        for j, _ in enumerate(ex.map(one, range(1, len(g) - 20))):
            if j % 250 == 0:
                print('对照', lab.dates[j + 1], flush=True)
    return result


if __name__ == '__main__':
    lab = Lab()
    np.savez(f'{CACHE}/peers.npz', dates=lab.dates, codes=lab.a['codes'], **compare(lab))
