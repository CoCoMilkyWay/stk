"""成本模型实验: 盘口样本 → 即时吃单成本的结构式因子模型
  成本 (一侧) = 吃 Q 元的成交均价相对中间价的偏离: 买入吃卖盘 = VWAP/mid − 1, 卖出吃买盘 = 1 − VWAP/mid; 全簿吃不完的余额按涨跌停价成交

  python cost/py/fit.py describe [--days N]
      分桶描述: 价格 / 流通市值 / 时段 / 板块 × 价差跳数 / 半价差 / 各金额吃单成本
  python cost/py/fit.py fit [--days N] [--by stock|day] [--folds 5] [--fe] [--cap 0.02] [--rows 500000] [--seed 1]
      K 折样本外验证 (按股 / 按日连续分块) + 基线 (固定千 1 / 一跳下限 / 只半价差) 与上限参照 (同股同日 / 同股他日的实际均值)
      + 分桶校准 + 全样本系数 → cost/data/model.json
  python3.11 跑 (numpy / pyarrow 版本见 requirements.txt); 大矩阵乘法 OPENBLAS_NUM_THREADS=16 即可, 线程再多只涨系统态

模型 (价位 tick = 0.01 元; Q_k = 金额网格第 k 段; ADV = 前 20 日均成交额):
  c_s(Q_k) = h + e_s,k
  h      = tick / (2·mid) · n         n = 价差跳数 ≥ 1,  E[n − 1 | x] = exp(x·β)           两侧共用
  e_s,k  = 超出半价差的走簿成本 ≥ 0   E[e_s,k | x] = exp(x·γ_s,k)                          逐侧逐金额段一套系数
  各式都是对数链接的泊松伪极大似然 (PPML): 目标可为 0, 估的是条件均值 (账上扣的是均值); 走簿目标封顶 cap
  预测沿金额网格取累计最大 (成本随 Q 不降); 网格间的 Q 按 ln Q 线性插值; 预测时 h 的 mid 以 px 代
  盘口 (mid / 价差 / 走簿) 只作目标; 暴露 x 只取实盘可得的日线 + 分钟 K, 全部在 T 时刻事前可知, 见 design():
    盘前日频 (价格 / 市值 / ADV / 波动 / 笔均额 / Amihud / 高低幅 / 板块 / ST / 涨跌停距离)
    + D 当日 T 时已走完的分钟 K (最近收盘价 px / 近 5、30 根与当日至此的成交额 / 实现波动 / 高低幅 / 有成交占比 / 分钟 Amihud / 今日涨跌) + 时段
    + D−1 全天分钟 K (分钟 Amihud / 一价到底占比 / Roll 价差 / 高低幅 / 有成交占比 / 实现波动)
    + 全市场 (前一日 / T 所在 5 分钟段起点的截面状态)
    + 非线性: 连续量先缩尾到拟合样本 0.1% / 99.9% 分位; 主要连续量的中心化平方与分位折线 (hinge) + ladv、ladv² 与各暴露的交乘 (同一金额段内 ladv = ln Q − ln(Q/ADV): 规模弹性随暴露变)
  --fe: 加每日一个截距 α_d (全市场流动性因子, 对仗风险模型的因子收益): 量出日度量能解释多少, 全市场暴露即其事前代理
"""

import argparse
import json

import numpy as np

from data import (
    BOARDS,
    DAY_END,
    ROOT,
    TICK,
    Bars,
    Panel,
    asset_codes,
    board_of,
    load_samples,
)

TOD = (
    ("09:30", 34200),
    ("09:35", 34500),
    ("10:00", 36000),
    ("10:30", 37800),
    ("11:00", 39600),
    ("13:00", 46800),
    ("13:30", 48600),
    ("14:00", 50400),
    ("14:30", 52200),
)
TOD_BASE = 3  # 10:30 段作时段哑元的基准
SIDES = ("sell", "buy")  # 下标同 Record: 0 = 卖出吃买盘, 1 = 买入吃卖盘
FIXED = 1e-3  # 现行固定冲击 (Fee::impact)
CONT_MIN = 237  # 连续竞价分钟数
PRICE_EDGES = (0, 3, 5, 10, 20, 50, 100, np.inf)
MCAP_EDGES = (0, 20, 50, 100, 300, 1000, np.inf)  # 亿
SHOW_WAN = (1, 5, 30, 100)
SQUARE = ("lp", "lmcap", "ladv", "lvol", "lats")  # 中心化平方
SPLINE = (
    "lp",
    "lmcap",
    "ladv",
    "lvol",
    "lats",
    "lilliq",
    "lhl",
    "lhl1m",
    "lrv",
)  # 分位折线
KNOTS = (0.1, 0.3, 0.5, 0.7, 0.9)
WINSOR = (0.001, 0.999)  # 连续暴露的缩尾分位
CROSS = (
    "lp",
    "lmcap",
    "lvol",
    "lats",
    "lrv",
    "lhl1m",
    "trd1m",
    "lact30",
    "lsofar",
    "lil1m",
    "rday",
    "star",
    "chinext",
    "p_lil",
    "p_flat",
    "p_lhl",
)  # × ladv
CROSS2 = ("lp", "lvol", "lhl", "lact30", "lats")  # × ladv²


# ---------------------------------------------------------------- 样本 → 目标 + 事前量


def frame(days):
    rec, wan = load_samples(days)
    flags = rec["flags"]
    codes = asset_codes()
    board = np.array([board_of(c) for c in codes])[rec["asset"]]
    panel = Panel(np.unique(rec["date"]))
    ex = panel.exposures(rec["date"], rec["asset"])
    bars = Bars(rec["date"], rec["asset"])
    ex.update(
        {
            "now_" + k: v
            for k, v in bars.at(rec["date"], rec["asset"], rec["clock"], 30).items()
        }
    )
    prev = panel.prev(rec["date"])
    ex.update(
        {
            "prev_" + k: v
            for k, v in Bars(prev, rec["asset"])
            .at(prev, rec["asset"], np.full(len(rec), DAY_END), 240)
            .items()
        }
    )
    print(
        f"样本 {len(rec)} 条 / {len(np.unique(rec['date']))} 天 / {len(np.unique(rec['asset']))} 只"
    )
    print(
        f"  无盘口 {np.mean(flags == 0):.2%}  单边 (封板) {np.mean((flags == 1) | (flags == 2)):.2%}  "
        f"日频缺 (次新 / 停牌后) {np.mean(~np.isfinite(ex['adv']) | ~np.isfinite(ex['vol'])):.2%}"
    )
    for b in BOARDS:
        m = board == b
        if m.any():
            print(
                f"  {b:8s} {m.sum():9d} 条  单边 {np.mean((flags[m] == 1) | (flags[m] == 2)):.2%}"
            )

    mid = rec["mid"].astype(np.float64)
    bid1, ask1 = rec["px"][:, 0, 0].astype(np.float64), rec["px"][:, 1, 0].astype(
        np.float64
    )
    Q = wan.astype(np.float64) * 1e4
    vwap, left = rec["vwap"].astype(np.float64), rec["left"].astype(np.float64)
    lim = (ex["lower"], ex["upper"])
    c = np.empty(vwap.shape)
    with np.errstate(invalid="ignore", divide="ignore"):
        for s in (0, 1):
            sh = np.where(
                vwap[:, s] > 0, (Q - left[:, s]) / vwap[:, s], 0.0
            ) + np.where(left[:, s] > 0, left[:, s] / lim[s][:, None], 0.0)
            avg = Q / sh
            c[:, s] = 1.0 - avg / mid[:, None] if s == 0 else avg / mid[:, None] - 1.0
        n_tick = np.rint((ask1 - bid1) / TICK)
        h = (ask1 - bid1) / (2.0 * mid)
    ok = (flags == 3) & (mid > 0) & (n_tick >= 1) & np.isfinite(c).all((1, 2))
    for k in ("adv", "vol", "fmcap", "ats", "hl", "amt1"):
        ok &= np.isfinite(ex[k]) & (ex[k] > 0)
    ok &= np.isfinite(ex["illiq"]) & np.isfinite(ex["now_px"])
    print(f"  建模用 {ok.sum()} 条 ({ok.mean():.2%})")

    F = {k: v[ok] for k, v in ex.items()}
    F.update(
        date=rec["date"][ok],
        asset=rec["asset"][ok],
        clock=rec["clock"][ok],
        board=board[ok],
        mid=mid[ok],
        n_tick=n_tick[ok],
        h=h[ok],
        c=c[ok],
        wan=wan,
    )
    F["tod"] = np.searchsorted([t for _, t in TOD], F["clock"], side="right") - 1
    F["days"], F["g"] = np.unique(F["date"], return_inverse=True)
    market_now(F, bars)
    return F


def market_now(F, bars):
    """T 时刻的全市场盘中状态: 同日样本股在 T 所在 5 分钟段起点 (≤ T) 的分钟 K 量的截面中位: 今日至此收益 / 盘中波动比"""
    cell = F["clock"] // 300
    F["m_retT"], F["m_rvT"] = np.zeros(len(cell)), np.ones(len(cell))
    stock = np.unique(F["g"].astype(np.int64) * 100000 + F["asset"], return_index=True)[
        1
    ]  # 每 (日, 股) 一行: 取其 pre_close / vol

    def median(x, empty):
        out, k = np.full(len(x), empty), np.isfinite(x).sum(1) >= 20
        out[k] = np.nanmedian(x[k], 1)
        return out

    for d in range(len(F["days"])):
        rows = np.nonzero(F["g"] == d)[0]
        cells = np.unique(cell[rows])
        S, C = (x.ravel() for x in np.meshgrid(stock[F["g"][stock] == d], cells))
        st = bars.at(F["date"][S], F["asset"][S], C * 300, 30)
        with np.errstate(invalid="ignore", divide="ignore"):
            ret = np.log(st["px"] / F["pre_close"][S]).reshape(len(cells), -1)
            rv = (st["rv"] * np.sqrt(CONT_MIN) / F["vol"][S]).reshape(len(cells), -1)
        at = np.searchsorted(cells, cell[rows])
        F["m_retT"][rows], F["m_rvT"][rows] = median(ret, 0.0)[at], median(rv, 1.0)[at]


def design(F, fe):
    """事前暴露 X (行 = 样本, float32) + 截距组 (常数列, 或 fe 时每日一个哑元 = 日固定效应 α_d, 列名 d<日>) 及其列号
    + 变换参数 trans (平方项的中心 / 折线的结点: 实盘复现同一 X); 恒为 0 / 恒为 1 的暴露列剔掉 (该板块 / 时段没有样本)"""
    n = len(F["now_px"])
    px, adv, vol = F["now_px"], F["adv"], F["vol"]
    pace = adv / (CONT_MIN * 60.0)  # 每秒的平均成交额
    with np.errstate(invalid="ignore", divide="ignore"):
        rv = (
            F["now_rv"] * np.sqrt(CONT_MIN) / vol
        )  # 盘中近 30 根分钟 K 的实现波动 / 前 20 日日波动
        up, dn = np.nan_to_num(F["upper"] / px - 1.0, nan=1.0), np.nan_to_num(
            1.0 - F["lower"] / px, nan=1.0
        )
        il, pil = F["now_il"] * 1e8, F["prev_il"] * 1e8  # 每亿元成交的 Σ|分钟收益|
        rday = np.clip(
            np.log(px / F["pre_close"]) * 100.0, -20.0, 20.0
        )  # 今日至此涨跌 (%)
    rv_na = ~np.isfinite(rv)
    near = lambda d: np.clip(1.0 - d / 0.02, 0.0, 1.0)  # 距涨 / 跌停 2% 以内线性升到 1
    ticks = lambda x: np.log(
        np.nan_to_num(x, nan=0.0) * px / TICK + 0.5
    )  # 收益尺度 → 跳数的对数
    lil = lambda x: np.where(np.isfinite(x), np.log(np.clip(x, 1e-3, 1e4)), 0.0)
    cols = {
        "lp": np.log(px),
        "lmcap": np.log(F["fmcap"] / 1e8),
        "ladv": np.log(adv / 1e8),
        "lvol": np.log(vol),
        "lact": np.clip(
            np.log((F["now_amt5"] + 1e4) / (pace * 300.0)), -6.0, 4.0
        ),  # 近 5 根分钟 K 成交额 / 日频节奏
        "lact30": np.clip(
            np.log((F["now_amt"] + 1e4) / (pace * 1800.0)), -6.0, 4.0
        ),  # 近 30 根
        "lsofar": np.clip(
            np.log(
                (F["now_sofar"] + 1e5) / (pace * 60.0 * np.maximum(F["now_nbar"], 1))
            ),
            -6.0,
            4.0,
        ),  # 当日至此
        "lats": np.log(F["ats"] / 1e4),  # 前 20 日笔均成交额 (万)
        "lilliq": np.log(
            np.maximum(F["illiq"] * 1e8, 1e-6)
        ),  # Amihud (每亿元成交的 |收益|)
        "lhl": np.log(F["hl"]),
        "lamt1": np.clip(np.log(F["amt1"] / adv), -4.0, 4.0),  # 前一日成交额 / ADV
        "lrv": np.where(
            rv_na, 0.0, np.log(np.clip(np.where(rv_na, 1.0, rv), 0.05, 20.0))
        ),
        "rv_na": rv_na,
        "lhl1m": ticks(F["now_hl"]),  # 近 30 根分钟 K 高低幅 (跳)
        "trd1m": np.nan_to_num(F["now_trd"], nan=0.0),  # 近 30 根分钟 K 有成交的占比
        "hl_na": ~np.isfinite(F["now_hl"]),
        "lil1m": lil(il),  # 近 30 根分钟 Amihud
        "il1m_na": ~np.isfinite(il),
        "rday": rday,
        "absrday": np.abs(rday),
        "up_near": near(up),
        "dn_near": near(dn),
        "st": F["st"] > 0,
        "p_lil": lil(pil),  # D−1 全天分钟 Amihud
        "p_na": ~np.isfinite(pil),
        "p_flat": np.nan_to_num(F["prev_flat"], nan=0.0),  # D−1 一价到底的 bar 占比
        "p_lroll": ticks(
            np.sqrt(np.maximum(np.nan_to_num(F["prev_roll"], nan=0.0), 0.0))
        ),  # D−1 Roll 价差 (跳)
        "p_lhl": ticks(F["prev_hl"]),
        "p_trd": np.nan_to_num(F["prev_trd"], nan=0.0),
        "p_lrv": ticks(F["prev_rv"]),
        "m_ret1": F["m_ret1"] * 100.0,  # 前一日全市场中位收益 (%)
        "m_labs1": np.log(F["m_abs1"]),
        "m_lhl1": np.log(F["m_hl1"]),
        "m_lamt1": np.log(F["m_amt1"]),
        "m_retT": np.clip(
            F["m_retT"] * 100.0, -8.0, 8.0
        ),  # 全市场今日至 T 所在 5 分钟段起点的中位收益 (%)
        "m_lrvT": np.log(np.clip(F["m_rvT"], 0.05, 20.0)),
    }
    bound = {k: np.quantile(v, WINSOR).tolist() for k, v in cols.items() if v.dtype != bool}
    for k, (lo, hi) in bound.items():  # 缩尾到拟合样本的分位: 外推不出 exp 的爆值
        cols[k] = np.clip(cols[k], lo, hi)
    trans = {
        "bound": bound,
        "center": {k: float(np.median(cols[k])) for k in SQUARE},
        "knots": {k: np.quantile(cols[k], KNOTS).tolist() for k in SPLINE},
    }
    for k, m in trans["center"].items():
        cols[k + "²"] = (cols[k] - m) ** 2
    for k, kn in trans["knots"].items():
        for j, v in enumerate(kn):
            cols[f"{k}>{j}"] = np.maximum(cols[k] - v, 0.0)
    for b in BOARDS[1:]:
        cols[b] = F["board"] == b
    for k, (name, _) in enumerate(TOD):
        if k != TOD_BASE:
            cols["t" + name] = F["tod"] == k
    for k in CROSS:
        cols["ladv·" + k] = cols["ladv"] * cols[k]
    for k in CROSS2:
        cols["ladv²·" + k] = cols["ladv²"] * cols[k]
    names = [k for k, v in cols.items() if np.ptp(np.asarray(v, np.float64)) > 0]
    X = np.column_stack([np.asarray(cols[k], np.float32) for k in names])
    if fe:
        D = np.zeros((n, len(F["days"])), np.float32)
        D[np.arange(n), F["g"]] = 1.0
        return (
            np.column_stack([X, D]),
            names + [f"d{d}" for d in F["days"]],
            list(range(len(names), len(names) + D.shape[1])),
            trans,
        )
    return np.column_stack([np.ones(n, np.float32), X]), ["const"] + names, [0], trans


# ---------------------------------------------------------------- PPML


def ppml(B, y, init, iters=60, tol=1e-8):
    """E[y] = exp(B·θ) 的泊松伪极大似然 (Newton, 泊松下 Fisher 信息即 Hessian); init = 每行恰有一列为 1 的列组 (常数列 / 日哑元), 初值置 ln ȳ"""
    K = B.shape[1]
    th = np.zeros(K)
    th[list(init)] = np.log(max(y.mean(), 1e-12))
    for _ in range(iters):
        mu = np.exp(np.clip(B @ th, -50, 30))
        H = (B * mu[:, None]).T @ B
        step = np.linalg.solve(H + 1e-10 * np.trace(H) / K * np.eye(K), B.T @ (y - mu))
        m = np.abs(step).max()
        th += step * min(1.0, 2.0 / m) if m > 0 else 0.0
        if m < tol:
            break
    return th


def train(F, X, rows, init):
    """→ (β (K,), γ (2 侧, A 段, K))"""
    B = X[rows].astype(np.float64)
    spread = ppml(B, F["n_tick"][rows] - 1.0, init)
    walk = np.array(
        [
            [ppml(B, F["e"][rows, s, k], init) for k in range(F["e"].shape[2])]
            for s in (0, 1)
        ]
    )
    return spread, walk


def predict(F, X, rows, model, cap):
    """→ (ĥ (n,), ê (n, 2, A)); 半价差 / 走簿各封顶 cap (同目标), 总成本沿金额取累计最大"""
    spread, walk = model
    h, e = np.empty(len(rows)), np.empty((len(rows),) + walk.shape[:2])
    for ch in np.array_split(np.arange(len(rows)), max(1, len(rows) // 200000)):
        B = X[rows[ch]].astype(np.float64)
        h[ch] = np.minimum(
            TICK
            / (2.0 * F["now_px"][rows[ch]])
            * (1.0 + np.exp(np.clip(B @ spread, -50, 30))),
            cap,
        )
        e[ch] = np.exp(np.clip(B @ walk.reshape(-1, walk.shape[2]).T, -50, 30)).reshape(
            len(ch), *walk.shape[:2]
        )
    c = np.maximum.accumulate(h[:, None, None] + np.minimum(e, cap), axis=2)
    return h, c - h[:, None, None]


# ---------------------------------------------------------------- 报表


def bps(x):
    return f"{x * 1e4:7.2f}"


def buckets(F):
    """分桶维: 名 → (各桶标签, 每行桶号)"""
    price = np.digitize(F["mid"], PRICE_EDGES[1:-1])
    mcap = np.digitize(F["fmcap"] / 1e8, MCAP_EDGES[1:-1])
    lab = lambda e: [f"[{e[i]:g},{e[i + 1]:g})" for i in range(len(e) - 1)]
    return {
        "价格 (元)": (lab(PRICE_EDGES), price),
        "流通市值 (亿)": (lab(MCAP_EDGES), mcap),
        "时段": ([n for n, _ in TOD], F["tod"]),
        "板块": (list(BOARDS), np.array([BOARDS.index(b) for b in F["board"]])),
    }


def table(title, head, rows):
    print(f"\n== {title}")
    w = [max(len(str(r[i])) for r in [head] + rows) for i in range(len(head))]
    for r in [head] + rows:
        print("  " + "  ".join(str(x).rjust(w[i]) for i, x in enumerate(r)))


def describe(F):
    wan = list(F["wan"])
    show = [wan.index(w) for w in SHOW_WAN if w in wan]
    floor = TICK / (2.0 * F["mid"])
    head = (
        ["桶", "条数", "一跳占比", "半价差bp", "一跳下限bp"]
        + [f"买{wan[k]}w" for k in show]
        + [f"卖{wan[k]}w" for k in show]
    )
    for title, (labels, idx) in buckets(F).items():
        rows = []
        for i, l in enumerate(labels):
            m = idx == i
            if m.sum() < 30:
                continue
            rows.append(
                [
                    l,
                    m.sum(),
                    f"{np.mean(F['n_tick'][m] == 1):.1%}",
                    bps(F["h"][m].mean()),
                    bps(floor[m].mean()),
                ]
                + [bps(F["c"][m, 1, k].mean()) for k in show]
                + [bps(F["c"][m, 0, k].mean()) for k in show]
            )
        table(f"{title} (成本 = 样本均值, bp)", head, rows)
    table(
        "金额网格 (全样本均值, bp)",
        ["万", "买", "卖", "买中位", "卖中位", "买>半价差占比"],
        [
            [
                w,
                bps(F["c"][:, 1, k].mean()),
                bps(F["c"][:, 0, k].mean()),
                bps(np.median(F["c"][:, 1, k])),
                bps(np.median(F["c"][:, 0, k])),
                f"{np.mean(F['c'][:, 1, k] > F['h'] + 1e-9):.1%}",
            ]
            for k, w in enumerate(wan)
        ],
    )


def metrics(Y, P):
    return (
        P.mean() / Y.mean(),
        np.abs(P - Y).mean(),
        1.0 - ((P - Y) ** 2).sum() / ((Y - Y.mean()) ** 2).sum(),
    )


def report(F, h_hat, e_hat):
    wan = list(F["wan"])
    Y = F["h"][:, None, None] + F["e"]
    floor = TICK / (2.0 * F["now_px"])
    _, cell = np.unique(
        F["asset"].astype(np.int64) * 4096 + F["g"], return_inverse=True
    )
    cnt = np.bincount(cell)
    _, stock = np.unique(F["asset"], return_inverse=True)
    scnt = np.bincount(stock)
    summary = []
    for s in (1, 0):
        rows = []
        for k, w in enumerate(wan):
            y = Y[:, s, k]
            csum = np.bincount(cell, y)
            oracle = (csum / cnt)[
                cell
            ]  # 同股同日的实际均值 (泄露, 只作"只用日频信息"的上限参照)
            other = scnt[stock] - cnt[cell]
            with np.errstate(
                invalid="ignore", divide="ignore"
            ):  # 同股他日的实际均值 (股票固有深度的上限参照; 只出现一天的股取模型)
                peer = np.where(
                    other > 0,
                    (np.bincount(stock, y)[stock] - csum[cell]) / other,
                    h_hat + e_hat[:, s, k],
                )
            cand = [
                np.full_like(y, FIXED),
                floor,
                h_hat,
                h_hat + e_hat[:, s, k],
                oracle,
                peer,
            ]
            r = [w, bps(y.mean())]
            for p in cand:
                bias, mae, r2 = metrics(y, p)
                r += [f"{bias:5.2f}", bps(mae), f"{r2:6.3f}"]
            rows.append(r)
            summary.append(
                (metrics(y, cand[3])[1], metrics(y, cand[3])[2], metrics(y, cand[0])[1])
            )
        head = ["万", "实际bp"] + [
            f"{n}{x}"
            for n in ("固定", "一跳", "半价差", "模型", "股日均", "股他日")
            for x in ("偏", "MAE", "R²")
        ]
        table(
            f"样本外 · {'买入' if s else '卖出'} (偏 = 预测均值 / 实际均值, MAE bp; 股日均 = 同股同日实际均值, 泄露上限)",
            head,
            rows,
        )
    s = np.array(summary)
    print(
        f"\n总览: 模型 MAE 均 {s[:, 0].mean() * 1e4:.2f}bp (固定 {s[:, 2].mean() * 1e4:.2f}bp), R² 均 {s[:, 1].mean():.3f}"
    )
    show = [wan.index(w) for w in SHOW_WAN if w in wan]
    P = h_hat[:, None, None] + e_hat
    for title, (labels, idx) in buckets(F).items():
        rows = []
        for i, l in enumerate(labels):
            m = idx == i
            if m.sum() < 30:
                continue
            rows.append(
                [l, m.sum()]
                + [
                    f"{bps(Y[m, s, k].mean())}/{bps(P[m, s, k].mean())}"
                    for s in (1, 0)
                    for k in show
                ]
            )
        table(
            f"样本外分桶 · 实际/模型 (bp) · {title}",
            ["桶", "条数"]
            + [f"{'买' if s else '卖'}{wan[k]}w" for s in (1, 0) for k in show],
            rows,
        )


def fit(F, args):
    F["e"] = np.clip(F["c"] - F["h"][:, None, None], 0.0, args.cap)
    X, names, init, trans = design(F, args.fe)
    print(f"  暴露 {X.shape[1]} 列; 每式一套 (价差 1 + 走簿 2 侧 × {len(F['wan'])} 段)")
    rng = np.random.default_rng(args.seed)
    if args.by == "stock":  # 按股随机分折: 同日的其他股训练 → 没见过的股
        assets = np.unique(F["asset"])
        fold_of = dict(zip(assets, rng.permutation(len(assets)) % args.folds))
        fold = np.array([fold_of[a] for a in F["asset"]])
    else:  # 按日连续分块: 别的时期训练 → 没见过的日 (模型不认股, 股在各期重现不泄露股的参数)
        fold = (F["g"] * args.folds) // len(F["days"])
    sub = lambda idx: np.sort(rng.choice(idx, min(len(idx), args.rows), replace=False))
    h_hat, e_hat = np.empty(len(fold)), np.empty(F["e"].shape)
    for f in range(args.folds):
        te = np.nonzero(fold == f)[0]
        h_hat[te], e_hat[te] = predict(
            F, X, te, train(F, X, sub(np.nonzero(fold != f)[0]), init), args.cap
        )
        print(f"  折 {f + 1}/{args.folds}: 测试 {len(te)} 条", flush=True)
    report(F, h_hat, e_hat)

    spread, walk = train(F, X, sub(np.arange(len(fold))), init)
    wan = [int(w) for w in F["wan"]]
    show = [wan.index(w) for w in SHOW_WAN if w in wan]
    expo = [i for i in range(X.shape[1]) if i not in init or not args.fe]
    table(
        "系数 (全样本)",
        ["暴露", "价差 β"]
        + [f"{'卖' if s == 0 else '买'}{wan[k]}w γ" for s in (0, 1) for k in show],
        [
            [names[i], f"{spread[i]:+.4f}"]
            + [f"{walk[s, k, i]:+.4f}" for s in (0, 1) for k in show]
            for i in expo
        ],
    )
    model = {
        "wan": wan,
        "cap": args.cap,
        "fe": args.fe,
        "names": names,
        "trans": trans,
        "spread": spread.tolist(),
        "walk": {SIDES[s]: walk[s].tolist() for s in (0, 1)},
    }
    if args.fe:
        act = np.log(
            np.array(
                [
                    np.nanmedian(F["amt_day"][F["g"] == i] / F["adv"][F["g"] == i])
                    for i in range(len(F["days"]))
                ]
            )
        )
        alpha = (
            ("价差", spread[init]),
            ("卖", walk[0][:, init].mean(0)),
            ("买", walk[1][:, init].mean(0)),
        )
        table(
            "日固定效应 α_d (走簿取各金额段均值) 与当日全市场活跃度 (样本股 当日成交额 / ADV 的中位) 的相关",
            ["式", "α 标准差", "corr(α, ln 活跃度)"],
            [
                [n, f"{a.std():.3f}", f"{np.corrcoef(a, act)[0, 1]:+.3f}"]
                for n, a in alpha
            ],
        )
        model["alpha"] = {
            "days": [int(d) for d in F["days"]],
            "spread": spread[init].tolist(),
            "sell": walk[0][:, init].tolist(),
            "buy": walk[1][:, init].tolist(),
        }
    out = ROOT / "cost" / "data" / "model.json"
    out.write_text(json.dumps(model, ensure_ascii=False, indent=1))
    print(f"\n系数 → {out}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=("describe", "fit"))
    ap.add_argument("--days", type=int, default=None, help="只读前 N 个样本日")
    ap.add_argument("--fe", action="store_true", help="加日固定效应")
    ap.add_argument("--folds", type=int, default=5)
    ap.add_argument(
        "--by",
        choices=("stock", "day"),
        default="stock",
        help="分折: 按股 / 按日连续分块",
    )
    ap.add_argument("--cap", type=float, default=0.02, help="走簿目标封顶 (比例)")
    ap.add_argument("--rows", type=int, default=500000, help="每次拟合至多抽这么多行")
    ap.add_argument("--seed", type=int, default=1)
    args = ap.parse_args()
    F = frame(args.days)
    if args.cmd == "describe":
        describe(F)
    else:
        fit(F, args)


if __name__ == "__main__":
    main()
