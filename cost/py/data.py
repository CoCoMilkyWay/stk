"""成本模型实验的数据层: 盘口样本 (cost_sample 落盘) + 日频面板 (基本面 parquet → 事前暴露); 仓库数据只读

样本 = cost/data/samples/YYYYMMDD.bin, 字段表同 sample/Record.hpp (头带记录字节 / 档数 / 金额段, 对不上即断言)
面板 = output/data/fundamental/YYYY-MM/<表>.parquet (按月分片), 事前口径 = D 盘前可知:
  前收 pre_close(D) / 涨跌停 (D) / 流通股 a_float_shares (D) / ST (D) / 日线 D−1 及以前 (成交额 / 收益 / 高低 / 笔数; 个股与全市场截面)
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
        [("date", "<i4"), ("asset", "<u4"), ("clock", "<i4"), ("flags", "<u4"), ("mid", f4), ("last", f4),
         ("px", f4, (2, levels)), ("qty", f4, (2, levels)), ("side_amt", f4, (2,)),
         ("vwap", f4, (2, amts)), ("left", f4, (2, amts)),
         ("amt_b60", f4), ("amt_s60", f4), ("amt_300", f4), ("n_300", f4), ("amt_fwd300", f4), ("amt_sofar", f4), ("amt_day", f4),
         ("mid_m60", f4), ("mid_m300", f4), ("mid_p60", f4), ("mid_p300", f4), ("rv1m", f4), ("hl1m", f4), ("trd1m", f4)])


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
                                               "m_ret1", "m_abs1", "m_hl1", "m_amt1")}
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
        return out
