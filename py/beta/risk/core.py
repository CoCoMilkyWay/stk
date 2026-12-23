# 研究核: 面板派生量 + 事件研究 + 暴跌段 + 小盘池回测 (口径尽量同 beta/engine/risk)
import numpy as np, polars as pl, os, pickle
from common import CACHE
P = np.load(f'{CACHE}/panel.npz')
dates = P['dates']; codes = P['codes']; D, N = len(dates), len(codes)
code_ix = {c: i for i, c in enumerate(codes)}
close = P['close']; opn = P['open']; high = P['high']; low = P['low']; adj = P['adjust_factor']
ll = P['lower_limit']; ul = P['upper_limit']; amount = P['amount']; turn = P['turn']
st = P['st_status']; susp = P['suspended']; pls = P['price_limit_status']; warn = P['is_risk_warning']
tsh = P['total_shares']

def ffill(a):
    a = a.copy()
    m = np.isfinite(a)
    idx = np.where(m, np.arange(D)[:, None], 0)
    np.maximum.accumulate(idx, axis=0, out=idx)
    out = a[idx, np.arange(N)[None, :]]
    out[~np.isfinite(out)] = np.nan
    return out

traded = np.isfinite(close) & (close > 0)
listed = traded | (susp == 1)
ac = ffill(np.where(traded, close * adj, np.nan)).astype(np.float64)
tsh_f = ffill(tsh)
mcap = ffill(np.where(traded, close, np.nan)) * tsh_f
limdn = traded & ((pls == 1) | (close <= ll + 1e-4))
board = np.array([0 if c.startswith(('60', '00')) else 1 if c.startswith('30') else 2 if c.startswith('68') else 3 for c in codes])  # 0 主板 1 创业 2 科创
first_row = np.argmax(listed, axis=0)
age = np.arange(D)[:, None] - first_row[None, :]  # 上市后交易日数 (近似)
lr = np.log(ac[1:] / ac[:-1]); lr = np.vstack([np.full((1, N), np.nan), lr]); lr[~traded] = np.nan

def roll_std(x, w, minp):
    v = np.where(np.isfinite(x), x, 0.0); m = np.isfinite(x).astype(np.float64)
    c1 = np.cumsum(v, 0); c2 = np.cumsum(v * v, 0); cn = np.cumsum(m, 0)
    def win(c):
        o = c.copy(); o[w:] = c[w:] - c[:-w]; return o
    s1, s2, n = win(c1), win(c2), win(cn)
    with np.errstate(invalid='ignore', divide='ignore'):
        var = s2 / n - (s1 / n) ** 2
    out = np.sqrt(np.maximum(var, 0)); out[n < minp] = np.nan
    return out
vol60 = roll_std(lr, 60, 40)
yr = dates.astype('datetime64[Y]').astype(int) + 1970

# 基准: 行 b 在市成员按 vol60 五档 (+全体) 的 b→b+h 收盘收益中位 / b→b+1 开盘
H = [1, 2, 3, 5, 10, 20, 40, 60]
def build_bench():
    f = f'{CACHE}/bench.pkl'
    if os.path.exists(f):
        return pickle.load(open(f, 'rb'))
    bucket = np.full((D, N), 5, np.int8)
    bc = np.full((D, 6, len(H)), np.nan); bo = np.full((D, 6), np.nan)
    o1 = np.full((D, N), np.nan)
    o1[1:] = (opn[1:] * adj[1:]) / ac[:-1] - 1; o1[~traded] = np.nan
    for b in range(D):
        mem = listed[b] & np.isfinite(ac[b])
        v = vol60[b]
        ok = mem & np.isfinite(v)
        if ok.sum() > 50:
            q = np.quantile(v[ok], [0.2, 0.4, 0.6, 0.8])
            g = np.searchsorted(q, v[ok])
            bk = np.full(N, 5, np.int8); bk[np.where(ok)[0]] = g; bucket[b] = bk
        for gi in range(6):
            sel = mem if gi == 5 else (mem & (bucket[b] == gi))
            if sel.sum() < 10: continue
            for k, h in enumerate(H):
                if b + h < D:
                    bc[b, gi, k] = np.nanmedian(ac[b + h, sel] / ac[b, sel] - 1)
            if b + 1 < D:
                bo[b, gi] = np.nanmedian(o1[b + 1, sel])
    out = (bucket, bc, bo, o1)
    pickle.dump(out, open(f, 'wb'), protocol=4)
    return out
bucket, bench_c, bench_o, open_ret = build_bench()

# 暴跌段: 连续两日收盘封跌停 ∪ 5 日超额 ≤ −20%; 同股 20 日内不另起
def build_crash():
    """超额 = 减起点前一行同市值十分位 (在市成员) 的 5 日收益中位 (个股特质的暴跌, 剔除整段小盘崩盘)"""
    f = f'{CACHE}/crash.pkl'
    if os.path.exists(f):
        return pickle.load(open(f, 'rb'))
    x5 = np.full((D, N), np.nan)
    for s in range(1, D - 4):
        m = listed[s - 1] & np.isfinite(mcap[s - 1]) & np.isfinite(ac[s - 1]) & np.isfinite(ac[s + 4])
        r = ac[s + 4] / ac[s - 1] - 1
        idx = np.where(m)[0]
        if len(idx) < 100: continue
        dec = np.minimum((np.argsort(np.argsort(mcap[s - 1, idx])) * 10) // len(idx), 9)
        med = np.array([np.median(r[idx[dec == k]]) for k in range(10)])
        x5[s, idx] = r[idx] - med[dec]
    lim2 = np.zeros((D, N), bool); lim2[:-1] = limdn[:-1] & limdn[1:]
    trig = (lim2 | (x5 <= -0.20)) & np.vstack([np.zeros((1, N), bool), listed[:-1]])
    starts = np.zeros((D, N), bool); kind = np.zeros((D, N), np.int8)
    for i in range(N):
        last = -99
        for s in np.where(trig[:, i])[0]:
            if s - last > 20:
                starts[s, i] = True
                k = 0
                for t in range(s, min(s + 5, D)):
                    k |= (1 if lim2[t, i] else 0) | (2 if x5[t, i] <= -0.20 else 0)
                kind[s, i] = k; last = s
    out = (starts, kind, x5)
    pickle.dump(out, open(f, 'wb'), protocol=4)
    return out
crash_start, crash_kind, x5 = build_crash()
# pre[r, i] = 行 r 之后 20 日内 (r+1 … r+20) 有起跌
cs_cum = np.vstack([np.zeros((1, N)), np.cumsum(crash_start, 0)])
def crash_within(b, i, lo=1, hi=20):
    a = np.clip(b + lo, 0, D); z = np.clip(b + hi + 1, 0, D)
    return (cs_cum[z, i] - cs_cum[a, i]) > 0

# 小盘池 (近似): 主板 + 创业 + 科创, 非 ST, 上市 ≥ 250 交易日, 当日有成交; 市值最小 n 只
def small_pool(n=100, extra=None):
    elig = traded & (st == 0) & (board[None, :] <= 2) & (age >= 250) & np.isfinite(mcap)
    if extra is not None:
        elig &= extra
    m = np.where(elig, mcap, np.inf)
    rank = np.argsort(np.argsort(m, axis=1, kind='stable'), axis=1, kind='stable')
    return (rank < n) & elig

# ---- 事件 ----
def reaction(d, minute):
    """发布日 + 分 → 基准行 b (首个能反应的交易日前一行)"""
    d = np.asarray(d, dtype='datetime64[D]')
    cut = np.where(np.asarray(minute) >= 900, np.searchsorted(dates, d, 'right'), np.searchsorted(dates, d, 'left'))
    return cut - 1

pre_close = P['pre_close']
def study(ev):
    """ev: polars DataFrame 含 i, b (+ 任意列, 原样带出); 追加每事件的各期超额 (毛) + 净 + 暴跌"""
    i0 = ev['i'].to_numpy(); b0 = ev['b'].to_numpy()
    bc = np.clip(b0, 0, D - 1)
    ok = (b0 >= 1) & (b0 + 1 < D) & listed[bc, i0] & np.isfinite(ac[bc, i0])
    ev = ev.filter(pl.Series(ok)); i, b = i0[ok], b0[ok]
    g = bucket[b, i]
    out = {'d': dates[b], 'y': yr[b]}
    for k, h in enumerate(H):
        bh = np.minimum(b + h, D - 1)
        x = ac[bh, i] / ac[b, i] - 1 - bench_c[b, g, k]
        x[b + h >= D] = np.nan
        out[f'g{h}'] = x
    out['o1'] = open_ret[b + 1, i] - bench_o[b, g]
    # 净: 逐日 开盘 > 跌停 → 开盘价 / 最高 > 跌停 → 跌停价 (首个可交易, 日线近似); 25 日仍不可卖 → NaN
    net = np.full(len(i), np.nan); exit_day = np.full(len(i), -1)
    todo = np.ones(len(i), bool)
    for k in range(1, 26):
        t = np.minimum(b + k, D - 1)
        live = todo & (b + k < D) & traded[t, i]
        refc = ac[t - 1, i] / ac[b, i]
        po = live & (opn[t, i] > ll[t, i] + 1e-4)
        ph = live & ~po & (high[t, i] > ll[t, i] + 1e-4)
        net[po] = (refc * opn[t, i] / pre_close[t, i] - 1)[po]
        net[ph] = (refc * ll[t, i] / pre_close[t, i] - 1)[ph]
        exit_day[po | ph] = k
        todo &= ~(po | ph)
    ed = np.clip(exit_day, 1, 60)
    hk = np.clip(np.searchsorted(H, ed), 0, len(H) - 1)
    out['net'] = net - np.where(ed <= 1, bench_o[b, g], bench_c[b, g, hk])
    out['exit'] = exit_day
    out['crash'] = crash_within(b, i)
    return ev.with_columns(**{k: pl.Series(k, v) for k, v in out.items()}).with_columns(pl.col(pl.Float64).fill_nan(None))

def summarize(r, key='cond'):
    return r.group_by(key).agg(
        pl.len().alias('n'),
        pl.col('o1').median().alias('o1'),
        pl.col('g5').median().alias('g5'),
        pl.col('g20').median().alias('g20'),
        pl.col('g20').mean().alias('g20m'),
        pl.col('g60').median().alias('g60'),
        pl.col('g20').quantile(0.25).alias('g20q25'),
        pl.col('net').median().alias('net'),
        pl.col('crash').mean().alias('crash'),
        (pl.col('exit') == 1).mean().alias('sell1'),
    )
