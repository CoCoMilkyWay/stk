"""成本模型实验的数据层: 目标盘口 (cost_sample 落盘) + 事前暴露 (只取实盘可得的日线 + 分钟 K); 仓库数据只读

样本 = cost/data/samples/YYYYMMDD.bin, 字段表同 sample/Record.hpp (头带记录字节 / 档数 / 金额段, 对不上即断言); 只作目标
面板 = output/data/fundamental/YYYY-MM/<表>.parquet (按月分片), 事前口径 = D 盘前可知:
  前收 pre_close(D) / 涨跌停 (D) / 流通股 a_float_shares (D) / ST (D) / 日线 D−1 及以前 (成交额 / 收益 / 高低 / 笔数; 个股与全市场截面)
分钟 K = output/data/fundamental/YYYY-MM/bar1m/YYYY-MM-DD.parquet (OHLC / 量 / 额), 事前口径 = 时刻 T 已走完的 bar (结束时刻 ≤ T)
"""

import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
SAMPLES = ROOT / "cost" / "data" / "samples"
FUND = ROOT / "output" / "data" / "fundamental"
MAGIC = 0x504D5343
TICK = 0.01  # A 股最小价位 (元)
WIN = 20  # 日频回看窗 (交易日)


def record_dtype(levels, amts):
    f4 = "<f4"
    return np.dtype(
        [("date", "<i4"), ("asset", "<u4"), ("clock", "<i4"), ("flags", "<u4"), ("mid", f4),
         ("px", f4, (2, levels)), ("qty", f4, (2, levels)), ("side_amt", f4, (2,)),
         ("vwap", f4, (2, amts)), ("left", f4, (2, amts))])


def load_samples(days=None):
    """全部 (或前 days 个) 样本日 → (记录, 金额网格 万元)"""
    files = sorted(SAMPLES.glob("*.bin"))
    assert files, f"{SAMPLES} 下没有样本, 先跑 cost/build/cost_sample"
    files = files[:days] if days else files
    parts, wan = [], None
    for f in files:
        with open(f, "rb") as fh:
            magic, size, levels, amts = (int(x) for x in np.fromfile(fh, "<u4", 4))
            assert magic == MAGIC, f"{f}: 不是样本文件"
            w = np.fromfile(fh, "<u4", amts).astype(np.int64)
            n = int(np.fromfile(fh, "<u4", 1)[0])
            dt = record_dtype(levels, amts)
            assert dt.itemsize == size, f"{f}: 记录 {size} 字节, dtype {dt.itemsize} 字节 (字段表与 Record.hpp 不符)"
            r = np.fromfile(fh, dt, n)
            assert len(r) == n, f"{f}: 截断"
        assert wan is None or np.array_equal(wan, w), f"{f}: 金额网格与其他日不同, 清掉 cost/data/samples 重采"
        wan = w
        parts.append(r)
    return np.concatenate(parts), wan


def asset_codes():
    return json.loads((FUND / "asset_axis.json").read_text())["assets"]


BOARDS = ("sh", "sz", "star", "chinext", "bj")


def board_of(code):
    head, ex = code[:3], code[-2:]
    if ex == "BJ":
        return "bj"
    if head in ("688", "689"):
        return "star"
    if head in ("300", "301", "302", "309"):
        return "chinext"
    return "sh" if ex == "SH" else "sz"


def _ymd(col):
    """parquet 日期列 → int YYYYMMDD (字符串 / 整数 / 日期 / 时间戳皆可; 时间戳按其自带时区取日)"""
    t = col.type
    if pa.types.is_integer(t):
        return np.asarray(pc.cast(col, pa.int64()))
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        s = pc.utf8_slice_codeunits(pc.replace_substring(col, "-", ""), 0, 8)
    else:
        s = pc.strftime(pc.cast(col, pa.timestamp("s")) if pa.types.is_date(t) else col, format="%Y%m%d")
    return np.asarray(pc.cast(s, pa.int64()))


def _months(lo, hi):
    y, m = lo // 10000, lo // 100 % 100
    while y * 100 + m <= hi // 100:
        yield f"{y:04d}-{m:02d}"
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def _read(table, cols, lo, hi):
    """表 table 在 [lo, hi] 所在各月的 (日, 代码, {列: float64})"""
    ts = [pq.read_table(p, columns=["instrument", "date", *cols]) for m in _months(lo, hi) if (p := FUND / m / f"{table}.parquet").exists()]
    assert ts, f"{table}: {lo}~{hi} 没有分片"
    t = pa.concat_tables(ts, promote=True)
    d = _ymd(t.column("date"))
    ins = t.column("instrument").to_numpy(zero_copy_only=False).astype(str)
    keep = (d >= lo) & (d <= hi)
    return d[keep], ins[keep], {c: pc.cast(t.column(c), pa.float64()).to_numpy(zero_copy_only=False)[keep] for c in cols}


def _shift_days(ymd, n):
    d = np.datetime64(f"{ymd // 10000:04d}-{ymd // 100 % 100:02d}-{ymd % 100:02d}") + np.timedelta64(n, "D")
    y, m, dd = str(d).split("-")
    return int(y) * 10000 + int(m) * 100 + int(dd)


class Panel:
    """样本日所需的日频稠密格 [日 × A 轴], 日轴 = 日线有行的交易日"""

    def __init__(self, dates):
        lo, hi = _shift_days(int(dates.min()), -WIN * 3 - 15), int(dates.max())
        codes = asset_codes()
        index = {c: i for i, c in enumerate(codes)}
        d, ins, v = _read("cn_stock_real_bar1d", ["close", "pre_close", "amount", "high", "low", "deal_number"], lo, hi)
        self.days = np.unique(d)
        shape = (len(self.days), len(codes))

        def grid(d, ins, x, ffill=False):
            u, inv = np.unique(ins, return_inverse=True)
            a = np.array([index.get(s, -1) for s in u])[inv]
            keep = (a >= 0) & np.isin(d, self.days)
            g = np.full(shape, np.nan)
            g[np.searchsorted(self.days, d[keep]), a[keep]] = x[keep]
            if ffill:
                for i in range(1, shape[0]):
                    g[i] = np.where(np.isnan(g[i]), g[i - 1], g[i])
            return g

        self.close, self.pre_close, self.amount, self.high, self.low, self.deals = (
            grid(d, ins, v[c]) for c in ("close", "pre_close", "amount", "high", "low", "deal_number"))
        d, ins, v = _read("cn_stock_shares", ["a_float_shares"], lo, hi)
        self.fshares = grid(d, ins, v["a_float_shares"], ffill=True)
        d, ins, v = _read("cn_stock_limit_price", ["upper_limit", "lower_limit"], lo, hi)
        self.upper, self.lower = grid(d, ins, v["upper_limit"]), grid(d, ins, v["lower_limit"])
        d, ins, v = _read("cn_stock_status", ["st_status"], lo, hi)
        self.st = grid(d, ins, v["st_status"])
        # 全市场日度量 (日轴): 截面中位收益 / |收益| / 高低幅, 总成交额
        with np.errstate(invalid="ignore", divide="ignore"):
            r = np.log(self.close / self.pre_close)
            hl = np.log(self.high / self.low)
        r[~np.isfinite(r)], hl[~np.isfinite(hl)] = np.nan, np.nan
        self.m_ret, self.m_abs, self.m_hl = np.nanmedian(r, 1), np.nanmedian(np.abs(r), 1), np.nanmedian(hl, 1)
        self.m_amt = np.nansum(self.amount, 1)

    def exposures(self, date, asset):
        """各样本 (日, 资产) 的事前日频量; 缺 = NaN"""
        n = len(date)
        out = {k: np.full(n, np.nan) for k in ("pre_close", "adv", "vol", "fmcap", "upper", "lower", "st", "ats", "illiq", "hl", "amt1",
                                               "m_ret1", "m_abs1", "m_hl1", "m_amt1", "amt_day")}
        with np.errstate(invalid="ignore", divide="ignore"):
            ret = np.log(self.close / self.pre_close)
            hl = np.log(self.high / self.low)
            illiq = np.abs(ret) / self.amount
        for x in (ret, hl, illiq):
            x[~np.isfinite(x)] = np.nan
        avg = lambda w: np.nansum(w, 0) / np.maximum(np.isfinite(w).sum(0), 1)
        for D in np.unique(date):
            i = int(np.searchsorted(self.days, D))
            rows = np.nonzero(date == D)[0]
            if i >= len(self.days) or self.days[i] != D or i < WIN:
                continue
            a = asset[rows].astype(np.int64)
            w_amt, w_ret = self.amount[i - WIN:i, a], ret[i - WIN:i, a]
            n_amt, n_ret = np.isfinite(w_amt).sum(0), np.isfinite(w_ret).sum(0)
            full = (n_amt >= WIN // 2) & (n_ret >= WIN // 2)
            m_ret = np.nansum(w_ret, 0) / np.maximum(n_ret, 1)
            adv = np.nansum(w_amt, 0) / np.maximum(n_amt, 1)
            vol = np.sqrt(np.nansum((w_ret - m_ret) ** 2, 0) / np.maximum(n_ret - 1, 1))
            prev = np.where(np.isfinite(self.pre_close[i, a]), self.pre_close[i, a], self.close[i - 1, a])
            out["pre_close"][rows] = prev
            out["adv"][rows] = np.where(full, adv, np.nan)
            out["vol"][rows] = np.where(full, vol, np.nan)
            out["fmcap"][rows] = prev * self.fshares[i, a]
            out["upper"][rows] = self.upper[i, a]
            out["lower"][rows] = self.lower[i, a]
            out["st"][rows] = self.st[i, a]
            out["ats"][rows] = np.where(full, np.nansum(w_amt, 0) / np.nansum(self.deals[i - WIN:i, a], 0), np.nan)  # 笔均成交额
            out["illiq"][rows] = np.where(full, avg(illiq[i - WIN:i, a]), np.nan)  # Amihud: |日收益| / 成交额
            out["hl"][rows] = np.where(full, avg(hl[i - WIN:i, a]), np.nan)  # 日内高低幅
            out["amt1"][rows] = self.amount[i - 1, a]  # 前一日成交额
            out["m_ret1"][rows], out["m_abs1"][rows], out["m_hl1"][rows] = self.m_ret[i - 1], self.m_abs[i - 1], self.m_hl[i - 1]  # 前一日全市场
            out["m_amt1"][rows] = self.m_amt[i - 1] / self.m_amt[i - WIN:i].mean()  # 前一日全市场成交额 / 前 20 日均
            out["amt_day"][rows] = self.amount[i, a]  # 当日成交额 (事后, 只作 --fe 诊断, 不可作暴露)
        return out


# bar1m 每日 241 根的结束时刻 (自零点的秒): 09:25 撮合 + 09:31..11:30 + 13:01..15:00; bar k 在 T ≥ BAR_END[k] 时已走完
BAR_END = np.r_[9 * 3600 + 25 * 60, 9 * 3600 + 31 * 60 + 60 * np.arange(120), 13 * 3600 + 60 + 60 * np.arange(120)]


def _prefix(x):
    """沿 bar 轴的前缀和: P[:, j] = Σ_{k<j} x[:, k]"""
    return np.concatenate([np.zeros((len(x), 1)), np.cumsum(x, 1)], 1)


class Bars:
    """样本 (日, 资产) 的当日分钟 K → 任意时刻 T 的盘中事前量 (只用 T 时已走完的 bar):
    px = 最近一根的收盘 (源对无成交 bar 已沿用前价); 窗 = 连续竞价的最近 W 根 (撮合 bar 只作首个收益的前价)
      amt5 = 近 5 根成交额; rv1m = 近 30 个逐根收盘对数收益的均方根 (≥ 10 个, 否则 NaN)
      hl1m = 近 30 根里有成交的 bar 的 ln(高 / 低) 均值 (无 = NaN); trd1m = 这 30 根里有成交的占比"""

    def __init__(self, date, asset):
        codes = asset_codes()
        self.day = {}
        for D in np.unique(date):
            ids = np.unique(asset[date == D])
            ym = f"{D // 10000:04d}-{D // 100 % 100:02d}"
            t = pq.read_table(FUND / ym / "bar1m" / f"{ym}-{D % 100:02d}.parquet", columns=["date", "instrument", "close", "high", "low", "volume", "amount"])
            t = t.filter(pc.is_in(t.column("instrument"), value_set=pa.array([codes[a] for a in ids])))
            index = {codes[a]: i for i, a in enumerate(ids)}
            s = np.array([index[c] for c in t.column("instrument").to_pylist()], np.int64)
            sec = np.asarray(pc.cast(t.column("date"), pa.int64())) // 10**9 % 86400
            k = np.searchsorted(BAR_END, sec)
            assert (k < len(BAR_END)).all() and (BAR_END[k] == sec).all(), f"{D}: bar1m 有不在 241 根网格上的时刻"
            g = {c: np.zeros((len(ids), len(BAR_END))) for c in ("close", "high", "low", "volume", "amount")}
            for c, x in g.items():
                x[s, k] = np.asarray(t.column(c).to_numpy(zero_copy_only=False), np.float64)
            close = g["close"]
            close = close[np.arange(len(ids))[:, None], np.maximum.accumulate(np.where(close > 0, np.arange(len(BAR_END)), 0), 1)]  # 缺 bar 沿用前价
            hi, lo = g["high"], g["low"]
            traded = (g["volume"] > 0) & (lo > 0)
            with np.errstate(invalid="ignore", divide="ignore"):
                r = np.log(close[:, 1:] / close[:, :-1])
                hl = np.where(traded, np.log(hi / lo), 0.0)
                clv = np.where(traded & (hi > lo), (2.0 * g["close"] - hi - lo) / (hi - lo), 0.0)
            ok = np.c_[np.zeros(len(ids), bool), np.isfinite(r)]
            r = np.c_[np.zeros(len(ids)), np.where(ok[:, 1:], r, 0.0)]
            rr = np.c_[np.zeros(len(ids)), r[:, 1:] * r[:, :-1]]
            self.day[int(D)] = dict(ids=ids, close=close, amt=_prefix(g["amount"]), trd=_prefix(traded), hl=_prefix(hl), r2=_prefix(r * r), nr=_prefix(ok),
                                    absr=_prefix(np.abs(r)), flat=_prefix(traded & (hi == lo)), rr=_prefix(rr), clv=_prefix(clv),
                                    hi=np.maximum.accumulate(np.where(traded, hi, 0.0), 1), lo=np.minimum.accumulate(np.where(traded, lo, np.inf), 1))

    def at(self, date, asset, clock):
        n = len(date)
        out = {k: np.full(n, np.nan) for k in ("px", "amt5", "rv1m", "hl1m", "trd1m",
                                               "amt30", "sofar", "nbar", "illiq1m", "flat1m", "roll1m", "clv5", "px5", "hi_sofar", "lo_sofar")}
        for D, g in self.day.items():
            rows = np.nonzero(date == D)[0]
            s = np.searchsorted(g["ids"], asset[rows])
            assert (g["ids"][s] == asset[rows]).all(), f"{D}: 查询的资产不在本日分钟 K 里"
            m = np.searchsorted(BAR_END, clock[rows], side="right")  # 已走完的 bar 数
            assert (m >= 1).all(), "T 须在 09:25 撮合之后"
            win = lambda P, w: P[s, m] - P[s, np.maximum(1, m - w)]
            nw, tr, nr = m - np.maximum(1, m - 30), win(g["trd"], 30), win(g["nr"], 30)
            with np.errstate(invalid="ignore", divide="ignore"):
                out["px"][rows] = np.where(g["close"][s, m - 1] > 0, g["close"][s, m - 1], np.nan)
                out["amt5"][rows] = win(g["amt"], 5)
                out["rv1m"][rows] = np.where(nr >= 10, np.sqrt(win(g["r2"], 30) / nr), np.nan)
                out["hl1m"][rows] = np.where(tr > 0, win(g["hl"], 30) / tr, np.nan)
                out["trd1m"][rows] = np.where(nw > 0, tr / nw, np.nan)
                amt30 = win(g["amt"], 30)
                out["amt30"][rows] = amt30
                out["sofar"][rows] = g["amt"][s, m]
                out["nbar"][rows] = m - 1
                out["illiq1m"][rows] = np.where(amt30 > 0, win(g["absr"], 30) / amt30, np.nan)
                out["flat1m"][rows] = np.where(tr > 0, win(g["flat"], 30) / tr, np.nan)
                out["roll1m"][rows] = np.where(nr >= 10, -win(g["rr"], 30) / nr, np.nan)
                out["clv5"][rows] = win(g["clv"], 5) / np.maximum(win(g["trd"], 5), 1)
                out["px5"][rows] = g["close"][s, np.maximum(m - 6, 0)]
                out["hi_sofar"][rows] = g["hi"][s, m - 1]
                out["lo_sofar"][rows] = g["lo"][s, m - 1]
        return out
