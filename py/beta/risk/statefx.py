# 状态因子评估: F[r, i] (行 r 收盘可知) × 宇宙 U → 被标行的前瞻 20 日超额 / 特质暴跌率 / 提升; 小盘池剔除回测
import numpy as np, polars as pl, core
D, N = core.D, core.N
SPLIT_ROW = int(np.searchsorted(core.dates, np.datetime64('2021-01-01')))
START_ROW = int(np.searchsorted(core.dates, np.datetime64('2016-01-01')))
H = 20
fwd = np.full((D, N), np.nan); fwd[:-H] = core.ac[H:] / core.ac[:-H] - 1
ret1 = np.full((D, N), np.nan); ret1[:-1] = core.ac[1:] / core.ac[:-1] - 1
cw = np.zeros((D, N), bool)
cw[:-1] = (core.cs_cum[np.minimum(np.arange(1, D) + H, D)][:, :] - core.cs_cum[np.arange(1, D) + 0][:, :])[:, :] > 0  # 行 r: r+1 … r+20 内起跌

base_elig = core.traded & (core.st == 0) & (core.board[None, :] <= 2) & (core.age >= 250) & np.isfinite(core.mcap)
_U = {}
def universe(name):
    if name not in _U:
        if name == 'all': _U[name] = base_elig
        elif name == 'small': _U[name] = core.small_pool(100)
        elif name == 'small4': _U[name] = core.small_pool(400)
        else:
            import warn
            w = warn.build()[0]
            _U[name] = core.small_pool(100 if name == 'real' else 400, ~w)
    return _U[name]

_EX = {}
def excess(uname):
    if uname not in _EX:
        U = universe(uname)
        x = np.where(U, fwd, np.nan)
        _EX[uname] = (x - np.nanmean(x, axis=1, keepdims=True)).astype(np.float32)
    return _EX[uname]

def evaluate(F, uname='all'):
    U = universe(uname); EX = excess(uname)
    out = {}
    for per, lo, hi in [('全', START_ROW, D - H), ('内', START_ROW, SPLIT_ROW), ('外', SPLIT_ROW, D - H)]:
        u = U[lo:hi]; f = F[lo:hi] & u
        ex = EX[lo:hi]
        nf = f.sum(); nu = u.sum()
        c = cw[lo:hi]
        out[per] = dict(share=nf / max(nu, 1), n=int(nf), ex=float(np.nanmean(ex[f])) if nf else np.nan, exmed=float(np.nanmedian(ex[f])) if nf else np.nan,
                        crash=float(c[f].mean()) if nf else np.nan, base=float(c[u].mean()),
                        stocks=int(np.unique(np.where(f)[1]).size))
        out[per]['lift'] = out[per]['crash'] / out[per]['base'] if out[per]['base'] else np.nan
    return out

def pool_bt(extra=None, n=100, warned=True):
    """小盘池 (近似, warned = 先剔系统已有预警) 等权日调, 收盘到收盘; extra = 允许入池的掩码 (剔除 = ~F)"""
    if warned:
        import warn
        w = ~warn.build()[0]
        extra = w if extra is None else (extra & w)
    p = core.small_pool(n, extra)
    r = np.where(p[:-1], ret1[:-1], np.nan)
    daily = np.nanmean(r, axis=1)
    daily[~np.isfinite(daily)] = 0
    res = {}
    for per, lo, hi in [('全', START_ROW, D - 1), ('内', START_ROW, SPLIT_ROW), ('外', SPLIT_ROW, D - 1)]:
        d = daily[lo:hi]
        nav = np.cumprod(1 + d)
        res[per] = dict(ann=float(nav[-1] ** (252 / len(d)) - 1), mdd=float(np.min(nav / np.maximum.accumulate(nav)) - 1),
                        crash=int((core.crash_start[lo + 1:hi + 1] & p[lo:hi]).sum()))
    return res

def row(name, F, unames=('all', 'small4', 'small')):
    rec = {'factor': name}
    for u in unames:
        e = evaluate(F, u)
        for per in ('全', '内', '外'):
            for k in ('share', 'ex', 'lift'):
                rec[f'{u}_{per}_{k}'] = e[per][k]
        rec[f'{u}_n'] = e['全']['n']; rec[f'{u}_stk'] = e['全']['stocks']; rec[f'{u}_crash'] = e['全']['crash']
    return rec

def show(rows, unames=('all', 'small4', 'small')):
    df = pl.DataFrame(rows)
    cols = ['factor']
    for u in unames:
        cols += [f'{u}_n', f'{u}_stk', f'{u}_全_share', f'{u}_全_ex', f'{u}_内_ex', f'{u}_外_ex', f'{u}_crash', f'{u}_全_lift', f'{u}_内_lift', f'{u}_外_lift']
    with pl.Config(tbl_rows=300, tbl_cols=60, tbl_width_chars=600, fmt_str_lengths=24, float_precision=3):
        print(df.select([c for c in cols if c in df.columns]))
    return df

# ---- 快速池回测: 行内按市值预排一次, 剔除后取前 n 个允许的 ----
_ORD = None
def _order():
    global _ORD
    if _ORD is None:
        import warn
        elig = core.traded & (core.st == 0) & (core.board[None, :] <= 2) & (core.age >= 250) & np.isfinite(core.mcap) & ~warn.build()[0]
        m = np.where(elig, core.mcap, np.inf)
        o = np.argsort(m, axis=1, kind='stable')
        e = np.take_along_axis(elig, o, axis=1)
        r1 = np.take_along_axis(np.nan_to_num(ret1, nan=0.0), o, axis=1)
        cs = np.take_along_axis(cw, o, axis=1)
        _ORD = (o, e, r1, cs)
    return _ORD

def fast_bt(exclude=None, n=100, periods=(('全', START_ROW, D - 1), ('内', START_ROW, SPLIT_ROW), ('外', SPLIT_ROW, D - 1)), lag=1):
    """lag: 因子在行 r 亮, 行 r + lag 收盘才剔 (缺省晚一日: 当日封跌停卖不掉的保守近似)"""
    o, e, r1, cs = _order()
    if exclude is not None and lag:
        exclude = np.vstack([np.zeros((lag, N), bool), exclude[:-lag]])
    allow = e if exclude is None else e & ~np.take_along_axis(exclude, o, axis=1)
    pick = allow & (np.cumsum(allow, axis=1) <= n)
    k = pick.sum(1)
    daily = np.where(k > 0, (r1 * pick).sum(1) / np.maximum(k, 1), 0.0)
    res = {}
    for per, lo, hi in periods:
        d = daily[lo:hi]; nav = np.cumprod(1 + d)
        res[per] = dict(ann=float(nav[-1] ** (252 / len(d)) - 1), mdd=float(np.min(nav / np.maximum.accumulate(nav)) - 1),
                        crash=float((cs[lo:hi] & pick[lo:hi]).sum() / max(pick[lo:hi].sum(), 1)))
    return res
