# 公告实验底表: 离线读 all.bar 的日行 (含北交所和实际 flt_warn)，不依赖主程序。
import json
import struct
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE, ROOT, FUND

BAR = ROOT / 'output/features/all/bar'
DATA = Path(CACHE) / 'market.npz'
TITLES = Path(CACHE) / 'titles.parquet'
COLS = ('close_day pre_close open_day high_day lim_dn lim_up ts_valid cs_valid lb_entry_ok '
        'ab_shares total_shares board ind_l1 list_age delist_age st_level flt_susp flt_warn '
        'turn_day amount_day bs_eq bs_ta bs_tl pl_rev_ttm pl_np_ttm').split()


def daily(lib):
    level = lib['levels']['L_1day']
    width = len(lib['codes'])
    axis = 1469598103934665603
    for byte in (''.join(c + '\0' for c in lib['codes'])).encode():
        axis = ((axis ^ byte) * 1099511628211) % (1 << 64)
    expected = (0x325941445446, 2, len(level['cols']), width, axis, level['fingerprint'])
    slots = {c: 48 + 16 * level['cols'].index(c) for c in COLS}
    a = {c: np.zeros((len(lib['dates']), width), np.float32) for c in COLS}
    for b, ymd in enumerate(lib['dates']):
        d = str(ymd)
        raw = (BAR / d[:4] / d[4:6] / d[6:] / 'features_L_1day.bin').read_bytes()
        assert struct.unpack_from('<6Q', raw) == expected
        # SparseCodec: 只取第一行，沿时间的 XOR 差分不影响首行。
        for c, slot in slots.items():
            off, size, delta = struct.unpack_from('<QII', raw, slot)
            mask = np.frombuffer(raw, 'u1', (2 * width + 63) // 64 * 8, off)
            nz = np.unpackbits(mask, count=width, bitorder='little').view(bool)
            count = nz.sum()
            assert size >= mask.size + 2 * (count + 1) and delta <= 1
            a[c][b, nz] = np.frombuffer(raw, '<f2', count, off + mask.size)
    return a


def pools(a):
    close, board = a['close_day'], a['board']
    listed = ((close > 0) & (a['total_shares'] > 0) & (a['list_age'] >= 0) &
              ~(a['delist_age'] >= 0) & ~(a['flt_susp'] > 0.5) &
              (a['ind_l1'] >= 1) & (a['ind_l1'] <= 31) & (board >= 1) & (board <= 5))
    ok = listed & (board <= 4) & (a['st_level'] == 0) & ~(a['flt_warn'] > 0.5) & (a['ab_shares'] > 0)
    cap = np.where(ok, close * a['ab_shares'], np.inf)
    ix = np.argsort(cap, axis=1, kind='stable')[:, :400]
    small = np.zeros_like(ok)
    np.put_along_axis(small, ix, True, axis=1)
    assert ok[small].all()
    # Risk 看基准日持仓，日调池由前一交易日的选股行决定。
    return listed, np.vstack((np.zeros_like(small[:1]), small[:-1]))


def growth(a):
    close = a['close_day'][1:]
    pre = a['pre_close'][:-1]
    valid = (a['ts_valid'][1:] > 0.5) & (close > 0) & (pre > 0)
    g = np.ones_like(a['close_day'])
    for b, m in enumerate(valid):
        g[b + 1] = g[b]
        g[b + 1, m] = g[b, m].astype(float) * close[b, m] / pre[b, m]
    ok = valid & (a['cs_valid'][1:] > 0.5) & (a['lb_entry_ok'][1:] > 0)
    lr = np.where(ok, np.log(g[1:].astype(float) / g[:-1]), 0)

    def roll(x):
        s = np.vstack((np.zeros(g.shape[1]), x.cumsum(axis=0)))
        s[60:] -= s[:-60]
        return s

    n = roll(ok)
    n[n < 40] = np.nan
    vol = np.sqrt(np.maximum(roll(lr * lr) / n - (roll(lr) / n) ** 2, 0))
    return g, vol.astype('f4')


def benchmarks(a, g, vol, members):
    # 槽 0 = 次日开，1..20 = 收盘。缺波动率的事件用整个池的中位。
    groups = np.full(g.shape, 5, np.uint8)
    bench = np.full((len(g), 6, 21), np.nan, np.float32)
    for b in range(len(g) - 20):
        ix = np.flatnonzero(members[b])
        if not len(ix):
            continue
        v = vol[b]
        vs = np.sort(v[ix][np.isfinite(v[ix])])
        if len(vs):
            cut = vs[len(vs) * np.arange(1, 5) // 5]
            groups[b] = np.where(np.isfinite(v), np.searchsorted(cut, v), 5)
        path = g[b:b + 21, ix] / g[b, ix] - 1
        path[0] = np.where(a['ts_valid'][b + 1, ix] > 0.5, a['open_day'][b + 1, ix], np.nan)
        path[0] /= np.where(a['pre_close'][b, ix] > 0, a['pre_close'][b, ix], np.nan)
        path[0] -= 1
        for k in range(6):
            part = path if k == 5 else path[:, groups[b, ix] == k]
            if part.shape[1]:
                bench[b, k, 1:] = np.median(part[1:], axis=1)
                opens = part[0, np.isfinite(part[0])]
                if len(opens):
                    bench[b, k, 0] = np.median(opens)
    return groups, bench


def titles(codes, dates):
    fields = ['secCode', 'announcementTitle', 'announcementTime', 'announcementType']
    files = sorted(Path(FUND).glob('????-??/announcement.parquet'))
    q = pl.concat([pl.scan_parquet(f).select(fields) for f in files], how='vertical_relaxed')
    t = pl.col('announcementTime')
    title = pl.col('announcementTitle')
    code = pl.col('secCode').str.extract(r'(?:^|,)((?:60[0135]|00[0-4]|68[89]|30[0129]|[48]\d\d|92\d)\d{3})(?:,|$)')
    axis = {c[:6]: i for i, c in enumerate(codes)}
    assert len(axis) == len(codes)
    df = (q.filter(~pl.col('announcementType').fill_null('').str.starts_with('0120') &
                   ~title.str.contains('投资者关系|调研活动|接待|投资者关注'))
          .select(code.replace_strict(axis, default=-1).alias('i'), t.dt.date().alias('d'),
                  (t.dt.hour().cast(pl.Int32) * 60 + t.dt.minute()).alias('minute'), title.alias('title'))
          .filter(pl.col('i') >= 0).collect())
    d = df['d'].to_numpy()
    day = np.searchsorted(dates, d)
    b = np.where(df['minute'].to_numpy() >= 900, np.searchsorted(dates, d, 'right'), day) - 1
    return (df.with_columns(pl.Series('b', b), pl.Series('day', day))
            .filter(pl.col('b').is_between(0, len(dates) - 1)).sort(['i', 'd', 'minute', 'title']))


if __name__ == '__main__':
    lib = json.loads((BAR / 'lib.json').read_text())
    days = np.array([f'{s[:4]}-{s[4:6]}-{s[6:]}' for s in map(str, lib['dates'])], dtype='datetime64[D]')
    assert (days[1:] > days[:-1]).all()
    a = daily(lib)
    market, small = pools(a)
    g, vol = growth(a)
    print('日行', g.shape, days[0], days[-1], '池成员', market.sum(), small.sum(), flush=True)
    for name, members in [('all', market), ('s400', small)]:
        a[name] = members
        a[name + '_group'], a[name + '_bench'] = benchmarks(a, g, vol, members)
    np.savez(DATA, dates=days, codes=lib['codes'], g=g, **a)
    n = titles(lib['codes'], days)
    n.write_parquet(TITLES)
    print('公告', n.height)
