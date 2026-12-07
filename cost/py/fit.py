"""成本模型实验: 盘口样本 → 即时吃单成本的结构式因子模型
  成本 (一侧) = 吃 Q 元的成交均价相对中间价的偏离: 买入吃卖盘 = VWAP/mid − 1, 卖出吃买盘 = 1 − VWAP/mid; 全簿吃不完的余额按涨跌停价成交

  python cost/py/fit.py describe [--days N]
      分桶描述: 价格 / 流通市值 / 时段 / 板块 × 价差跳数 / 半价差 / 各金额吃单成本
  python cost/py/fit.py fit [--days N] [--by stock|day] [--folds 5] [--fe] [--cap 0.02] [--rows 500000] [--inter …] [--seed 1]
      K 折样本外验证 (按股 / 按日连续分块) + 基线 (固定千 1 / 一跳下限 / 只半价差) 与上限参照 (同股同日 / 同股他日的实际均值)
      + 分桶校准 + 全样本系数 → cost/data/model.json
  python3.11 跑 (numpy / pyarrow 版本见 requirements.txt); 大矩阵乘法 OPENBLAS_NUM_THREADS=16 即可, 线程再多只涨系统态

模型 (价位 tick = 0.01 元; Q = 金额网格; ADV = 前 20 日均成交额):
  c_s(Q) = h + e_s(Q)
  h      = tick / (2·mid) · n         n = 价差跳数 ≥ 1,  E[n − 1 | x] = exp(x·β)                                     两侧共用
  e_s(Q) = 超出半价差的走簿成本 ≥ 0   E[e_s | x, Q] = exp(x·γ_s + a_s,k + δ1_s·q + δ2_s·q² + q·x_sub·η_s)              逐侧
           q = ln(Q / ADV); a_k = 各金额段截距 (ln Q 的任意形); x_sub = 与 q 交乘的暴露 (--inter): 规模弹性随价格 / 规模 / 时段变
  两段都是对数链接的泊松伪极大似然 (PPML): 目标可为 0, 估的是条件均值 (账上扣的是均值); 走簿目标封顶 cap
  盘口 (mid / 价差 / 走簿) 只作目标; 暴露 x 只取实盘可得的日线 + 分钟 K, 全部在 T 时刻事前可知, 见 design():
    盘前日频 (价格 / 市值 / ADV / 波动 / 笔均额 / Amihud / 高低幅 / 板块 / ST / 涨跌停距离)
    + T 时已走完的分钟 K (最近收盘价 px / 近 5 根成交额 / 近 30 根实现波动 / 高低幅 / 有成交占比) + 时段
    + 全市场 (前一日 / T 所在 5 分钟段起点的截面状态); 预测时 h 的 mid 以 px 代
  --fe: 改用每日一个截距 α_d (全市场流动性因子, 对仗风险模型的因子收益): 量出日度量能解释多少, 全市场暴露即其事前代理
"""

import argparse
import json

import numpy as np

from data import BOARDS, ROOT, TICK, Bars, Panel, asset_codes, board_of, load_samples

TOD = (("09:30", 34200), ("09:35", 34500), ("10:00", 36000), ("10:30", 37800), ("11:00", 39600),
       ("13:00", 46800), ("13:30", 48600), ("14:00", 50400), ("14:30", 52200))
TOD_BASE = 3  # 10:30 段作时段哑元的基准
SIDES = ("sell", "buy")  # 下标同 Record: 0 = 卖出吃买盘, 1 = 买入吃卖盘
FIXED = 1e-3  # 现行固定冲击 (Fee::impact)
CONT_MIN = 237  # 连续竞价分钟数
PRICE_EDGES = (0, 3, 5, 10, 20, 50, 100, np.inf)
MCAP_EDGES = (0, 20, 50, 100, 300, 1000, np.inf)  # 亿
SHOW_WAN = (1, 5, 30, 100)
INTER = "lp,lp²,lmcap,ladv,lvol,lact,lats,lrv,lhl1m,trd1m,star,chinext,t09:30,t09:35,t13:30,t14:00,t14:30"  # 默认与 q 交乘的暴露


# ---------------------------------------------------------------- 样本 → 目标 + 事前量

def frame(days):
    rec, wan = load_samples(days)
    flags = rec["flags"]
    codes = asset_codes()
    board = np.array([board_of(c) for c in codes])[rec["asset"]]
    ex = Panel(np.unique(rec["date"])).exposures(rec["date"], rec["asset"])
    bars = Bars(rec["date"], rec["asset"])
    ex.update(bars.at(rec["date"], rec["asset"], rec["clock"]))
    print(f"样本 {len(rec)} 条 / {len(np.unique(rec['date']))} 天 / {len(np.unique(rec['asset']))} 只")
    print(f"  无盘口 {np.mean(flags == 0):.2%}  单边 (封板) {np.mean((flags == 1) | (flags == 2)):.2%}  "
          f"日频缺 (次新 / 停牌后) {np.mean(~np.isfinite(ex['adv']) | ~np.isfinite(ex['vol'])):.2%}")
    for b in BOARDS:
        m = board == b
        if m.any():
            print(f"  {b:8s} {m.sum():9d} 条  单边 {np.mean((flags[m] == 1) | (flags[m] == 2)):.2%}")

    mid = rec["mid"].astype(np.float64)
    bid1, ask1 = rec["px"][:, 0, 0].astype(np.float64), rec["px"][:, 1, 0].astype(np.float64)
    Q = wan.astype(np.float64) * 1e4
    vwap, left = rec["vwap"].astype(np.float64), rec["left"].astype(np.float64)
    lim = (ex["lower"], ex["upper"])
    c = np.empty(vwap.shape)
    with np.errstate(invalid="ignore", divide="ignore"):
        for s in (0, 1):
            sh = np.where(vwap[:, s] > 0, (Q - left[:, s]) / vwap[:, s], 0.0) + np.where(left[:, s] > 0, left[:, s] / lim[s][:, None], 0.0)
            avg = Q / sh
            c[:, s] = 1.0 - avg / mid[:, None] if s == 0 else avg / mid[:, None] - 1.0
        n_tick = np.rint((ask1 - bid1) / TICK)
        h = (ask1 - bid1) / (2.0 * mid)
    ok = (flags == 3) & (mid > 0) & (n_tick >= 1) & np.isfinite(c).all((1, 2))
    for k in ("adv", "vol", "fmcap", "ats", "hl", "amt1"):
        ok &= np.isfinite(ex[k]) & (ex[k] > 0)
    ok &= np.isfinite(ex["illiq"]) & np.isfinite(ex["px"])
    print(f"  建模用 {ok.sum()} 条 ({ok.mean():.2%})")

    F = {k: v[ok] for k, v in ex.items()}
    F.update(date=rec["date"][ok], asset=rec["asset"][ok], clock=rec["clock"][ok], board=board[ok], mid=mid[ok],
             n_tick=n_tick[ok], h=h[ok], c=c[ok], wan=wan)
    F["tod"] = np.searchsorted([t for _, t in TOD], F["clock"], side="right") - 1
    F["days"], F["g"] = np.unique(F["date"], return_inverse=True)
    market_now(F, bars)
    return F


def market_now(F, bars):
    """T 时刻的全市场盘中状态: 同日样本股在 T 所在 5 分钟段起点 (≤ T) 的分钟 K 量的截面中位: 今日至此收益 / 盘中波动比"""
    cell = F["clock"] // 300
    F["m_retT"], F["m_rvT"] = np.zeros(len(cell)), np.ones(len(cell))
    stock = np.unique(F["g"].astype(np.int64) * 100000 + F["asset"], return_index=True)[1]  # 每 (日, 股) 一行: 取其 pre_close / vol

    def median(x, empty):
        out, k = np.full(len(x), empty), np.isfinite(x).sum(1) >= 20
        out[k] = np.nanmedian(x[k], 1)
        return out

    for d in range(len(F["days"])):
        rows = np.nonzero(F["g"] == d)[0]
        cells = np.unique(cell[rows])
        S, C = (x.ravel() for x in np.meshgrid(stock[F["g"][stock] == d], cells))
        st = bars.at(F["date"][S], F["asset"][S], C * 300)
        with np.errstate(invalid="ignore", divide="ignore"):
            ret = np.log(st["px"] / F["pre_close"][S]).reshape(len(cells), -1)
            rv = (st["rv1m"] * np.sqrt(CONT_MIN) / F["vol"][S]).reshape(len(cells), -1)
        at = np.searchsorted(cells, cell[rows])
        F["m_retT"][rows], F["m_rvT"][rows] = median(ret, 0.0)[at], median(rv, 1.0)[at]


def design(F, fe):
    """事前暴露 X (行 = 样本) + 截距组 (常数列, 或 fe 时每日一个哑元 = 日固定效应 α_d, 列名 d<日>) 及其列号 + 平方项的中心;
    恒为 0 / 恒为 1 的暴露列剔掉 (该板块 / 时段没有样本)"""
    n = len(F["px"])
    px, adv, vol = F["px"], F["adv"], F["vol"]
    pace = adv * 300.0 / (CONT_MIN * 60.0)  # 300 秒的平均成交额
    with np.errstate(invalid="ignore", divide="ignore"):
        rv = F["rv1m"] * np.sqrt(CONT_MIN) / vol  # 盘中近 30 根分钟 K 的实现波动 / 前 20 日日波动
        up, dn = np.nan_to_num(F["upper"] / px - 1.0, nan=1.0), np.nan_to_num(1.0 - F["lower"] / px, nan=1.0)
    rv_na = ~np.isfinite(rv)
    near = lambda d: np.clip(1.0 - d / 0.02, 0.0, 1.0)  # 距涨 / 跌停 2% 以内线性升到 1
    cols = {
        "lp": np.log(px),
        "lmcap": np.log(F["fmcap"] / 1e8),
        "ladv": np.log(adv / 1e8),
        "lvol": np.log(vol),
        "lact": np.clip(np.log((F["amt5"] + 1e4) / pace), -6.0, 4.0),  # 近 5 根分钟 K 成交额 / 日频节奏
        "lats": np.log(F["ats"] / 1e4),  # 前 20 日笔均成交额 (万)
        "lilliq": np.log(np.maximum(F["illiq"] * 1e8, 1e-6)),  # Amihud (每亿元成交的 |收益|)
        "lhl": np.log(F["hl"]),
        "lamt1": np.clip(np.log(F["amt1"] / adv), -4.0, 4.0),  # 前一日成交额 / ADV
        "lrv": np.where(rv_na, 0.0, np.log(np.clip(np.where(rv_na, 1.0, rv), 0.05, 20.0))),
        "rv_na": rv_na,
        "lhl1m": np.log(np.nan_to_num(F["hl1m"], nan=0.0) * px / TICK + 0.5),  # 近 30 根分钟 K 高低幅 (跳)
        "trd1m": np.nan_to_num(F["trd1m"], nan=0.0),  # 近 30 根分钟 K 有成交的占比
        "hl_na": ~np.isfinite(F["hl1m"]),
        "up_near": near(up),
        "dn_near": near(dn),
        "st": F["st"] > 0,
        "m_ret1": F["m_ret1"] * 100.0,  # 前一日全市场中位收益 (%)
        "m_labs1": np.log(F["m_abs1"]),
        "m_lhl1": np.log(F["m_hl1"]),
        "m_lamt1": np.log(F["m_amt1"]),
        "m_retT": np.clip(F["m_retT"] * 100.0, -8.0, 8.0),  # 全市场今日至 T 所在 5 分钟段起点的中位收益 (%)
        "m_lrvT": np.log(np.clip(F["m_rvT"], 0.05, 20.0)),
    }
    center = {k: float(np.median(cols[k])) for k in ("lp", "lmcap", "ladv", "lvol", "lats")}
    for k, m in center.items():  # 中心化平方: 价格 / 规模对成本的驼峰形
        cols[k + "²"] = (cols[k] - m) ** 2
    for b in BOARDS[1:]:
        cols[b] = F["board"] == b
    for k, (name, _) in enumerate(TOD):
        if k != TOD_BASE:
            cols["t" + name] = F["tod"] == k
    names = [k for k, v in cols.items() if np.ptp(np.asarray(v, np.float64)) > 0]
    X = np.column_stack([np.asarray(cols[k], np.float64) for k in names])
    if fe:
        D = np.zeros((n, len(F["days"])))
        D[np.arange(n), F["g"]] = 1.0
        return np.column_stack([X, D]), names + [f"d{d}" for d in F["days"]], list(range(len(names), len(names) + D.shape[1])), center
    return np.column_stack([np.ones(n), X]), ["const"] + names, [0], center


# ---------------------------------------------------------------- PPML

def linear(th, B, q=None, Phi=None, sub=()):
    """线性指标 (n, A): B·γ + Φ(q)·φ + q·(B[sub]·η); q = None → (n, 1) 的 B·γ. Φ: (n, A, P) 规模基"""
    kB = B.shape[1]
    lin = B @ th[:kB]
    if q is None:
        return lin[:, None]
    P = Phi.shape[2]
    return lin[:, None] + (Phi.reshape(-1, P) @ th[kB:kB + P]).reshape(q.shape) + q * (B[:, list(sub)] @ th[kB + P:])[:, None]


def ppml(B, Y, q=None, Phi=None, sub=(), init=(0,), iters=60, tol=1e-8):
    """E[Y_ik] = exp(linear) 的泊松伪极大似然 (Newton, 泊松下 Fisher 信息即 Hessian): Y (n, A) = 金额网格各段, 各段共用 B 行与系数;
    规模项只经逐行聚合的权 (Σ_k μ·基) 进 Gram, 每步三次 n 行 Gram 与段数无关. init = 每行恰有一列为 1 的列组 (常数列 / 日哑元), 初值置 ln ȳ"""
    n, kB = B.shape
    sub = list(sub)
    Xs = B[:, sub]
    P = Phi.shape[2] if q is not None else 0
    K = kB + (P + len(sub) if q is not None else 0)
    th = np.zeros(K)
    th[list(init)] = np.log(max(Y.mean(), 1e-12))
    for _ in range(iters):
        mu = np.exp(np.clip(linear(th, B, q, Phi, sub), -50, 30))
        R = Y - mu
        H, grad = np.zeros((K, K)), np.zeros(K)
        H[:kB, :kB] = (B * mu.sum(1)[:, None]).T @ B
        grad[:kB] = B.T @ R.sum(1)
        if q is not None:
            a, c = kB, kB + P  # φ / η 的起位
            mq = (mu * q).sum(1)
            Pm = Phi * mu[:, :, None]
            H[:kB, a:c], H[:kB, c:] = B.T @ Pm.sum(1), (B * mq[:, None]).T @ Xs
            H[a:c, a:c] = Pm.reshape(-1, P).T @ Phi.reshape(-1, P)
            H[a:c, c:] = (Pm * q[:, :, None]).sum(1).T @ Xs
            H[c:, c:] = (Xs * (mu * q * q).sum(1)[:, None]).T @ Xs
            grad[a:c], grad[c:] = R.reshape(-1) @ Phi.reshape(-1, P), Xs.T @ (R * q).sum(1)
            H = np.triu(H) + np.triu(H, 1).T
        step = np.linalg.solve(H + 1e-10 * np.trace(H) / K * np.eye(K), grad)
        m = np.abs(step).max()
        th += step * min(1.0, 2.0 / m) if m > 0 else 0.0
        if m < tol:
            break
    return th


class QGrid:
    """金额网格的规模量 q = ln(Q_k / ADV) (n, A) 与规模基 Φ = [q, q², 1{k} (k ≥ 1: 各金额段一个截距, 吸收 ln Q 的任意形)];
    规模弹性另随暴露变: + q · x_sub·η (sub = 与 q 交乘的暴露)"""

    def __init__(self, F, names, inter):
        self.q = np.log(F["wan"][None, :] * 1e4 / F["adv"][:, None])
        self.sub = [names.index(n) for n in inter if n in names]
        self.names = ["q", "q²"] + [f"段{w}w" for w in F["wan"][1:]] + ["q·" + names[i] for i in self.sub]

    def phi(self, rows):
        q = self.q[rows]
        n, A = q.shape
        return np.ascontiguousarray(np.concatenate([q[:, :, None], (q * q)[:, :, None], np.broadcast_to(np.eye(A)[None, :, 1:], (n, A, A - 1))], 2))


def train(F, X, Zq, rows, init):
    B = X[rows]
    spread = ppml(B, (F["n_tick"][rows] - 1.0)[:, None], init=init)
    q, Phi = Zq.q[rows], Zq.phi(rows)
    walk = [ppml(B, F["e"][rows, s], q, Phi, Zq.sub, init) for s in (0, 1)]
    return spread, walk


def predict(F, X, Zq, rows, model):
    spread, walk = model
    B = X[rows]
    h = TICK / (2.0 * F["px"][rows]) * (1.0 + np.exp(linear(spread, B)[:, 0]))
    q, Phi = Zq.q[rows], Zq.phi(rows)
    e = np.stack([np.exp(linear(th, B, q, Phi, Zq.sub)) for th in walk], 1)
    return h, e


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
    head = ["桶", "条数", "一跳占比", "半价差bp", "一跳下限bp"] + [f"买{wan[k]}w" for k in show] + [f"卖{wan[k]}w" for k in show]
    for title, (labels, idx) in buckets(F).items():
        rows = []
        for i, l in enumerate(labels):
            m = idx == i
            if m.sum() < 30:
                continue
            rows.append([l, m.sum(), f"{np.mean(F['n_tick'][m] == 1):.1%}", bps(F["h"][m].mean()), bps(floor[m].mean())]
                        + [bps(F["c"][m, 1, k].mean()) for k in show] + [bps(F["c"][m, 0, k].mean()) for k in show])
        table(f"{title} (成本 = 样本均值, bp)", head, rows)
    table("金额网格 (全样本均值, bp)", ["万", "买", "卖", "买中位", "卖中位", "买>半价差占比"],
          [[w, bps(F["c"][:, 1, k].mean()), bps(F["c"][:, 0, k].mean()), bps(np.median(F["c"][:, 1, k])), bps(np.median(F["c"][:, 0, k])),
            f"{np.mean(F['c'][:, 1, k] > F['h'] + 1e-9):.1%}"] for k, w in enumerate(wan)])


def metrics(Y, P):
    return P.mean() / Y.mean(), np.abs(P - Y).mean(), 1.0 - ((P - Y) ** 2).sum() / ((Y - Y.mean()) ** 2).sum()


def report(F, h_hat, e_hat):
    wan = list(F["wan"])
    Y = F["h"][:, None, None] + F["e"]
    floor = TICK / (2.0 * F["px"])
    _, cell = np.unique(F["asset"].astype(np.int64) * 4096 + F["g"], return_inverse=True)
    cnt = np.bincount(cell)
    _, stock = np.unique(F["asset"], return_inverse=True)
    scnt = np.bincount(stock)
    summary = []
    for s in (1, 0):
        rows = []
        for k, w in enumerate(wan):
            y = Y[:, s, k]
            csum = np.bincount(cell, y)
            oracle = (csum / cnt)[cell]  # 同股同日的实际均值 (泄露, 只作"只用日频信息"的上限参照)
            other = scnt[stock] - cnt[cell]
            with np.errstate(invalid="ignore", divide="ignore"):  # 同股他日的实际均值 (股票固有深度的上限参照; 只出现一天的股取模型)
                peer = np.where(other > 0, (np.bincount(stock, y)[stock] - csum[cell]) / other, h_hat + e_hat[:, s, k])
            cand = [np.full_like(y, FIXED), floor, h_hat, h_hat + e_hat[:, s, k], oracle, peer]
            r = [w, bps(y.mean())]
            for p in cand:
                bias, mae, r2 = metrics(y, p)
                r += [f"{bias:5.2f}", bps(mae), f"{r2:6.3f}"]
            rows.append(r)
            summary.append((metrics(y, cand[3])[1], metrics(y, cand[3])[2], metrics(y, cand[0])[1]))
        head = ["万", "实际bp"] + [f"{n}{x}" for n in ("固定", "一跳", "半价差", "模型", "股日均", "股他日") for x in ("偏", "MAE", "R²")]
        table(f"样本外 · {'买入' if s else '卖出'} (偏 = 预测均值 / 实际均值, MAE bp; 股日均 = 同股同日实际均值, 泄露上限)", head, rows)
    s = np.array(summary)
    print(f"\n总览: 模型 MAE 均 {s[:, 0].mean() * 1e4:.2f}bp (固定 {s[:, 2].mean() * 1e4:.2f}bp), R² 均 {s[:, 1].mean():.3f}")
    show = [wan.index(w) for w in SHOW_WAN if w in wan]
    P = h_hat[:, None, None] + e_hat
    for title, (labels, idx) in buckets(F).items():
        rows = []
        for i, l in enumerate(labels):
            m = idx == i
            if m.sum() < 30:
                continue
            rows.append([l, m.sum()] + [f"{bps(Y[m, s, k].mean())}/{bps(P[m, s, k].mean())}" for s in (1, 0) for k in show])
        table(f"样本外分桶 · 实际/模型 (bp) · {title}", ["桶", "条数"] + [f"{'买' if s else '卖'}{wan[k]}w" for s in (1, 0) for k in show], rows)


def fit(F, args):
    F["e"] = np.clip(F["c"] - F["h"][:, None, None], 0.0, args.cap)
    X, names, init, center = design(F, args.fe)
    Zq = QGrid(F, names, args.inter.split(",") if args.inter else [])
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
        model = train(F, X, Zq, sub(np.nonzero(fold != f)[0]), init)
        h_hat[te], e_hat[te] = predict(F, X, Zq, te, model)
        print(f"  折 {f + 1}/{args.folds}: 测试 {len(te)} 条")
    report(F, h_hat, e_hat)

    spread, walk = train(F, X, Zq, sub(np.arange(len(fold))), init)
    kB = X.shape[1]
    expo = [i for i in range(kB) if i not in init or not args.fe]
    table("系数 (全样本)", ["暴露", "价差 β", "卖 γ", "买 γ"],
          [[names[i], f"{spread[i]:+.4f}", f"{walk[0][i]:+.4f}", f"{walk[1][i]:+.4f}"] for i in expo]
          + [[n, "", f"{walk[0][kB + j]:+.4f}", f"{walk[1][kB + j]:+.4f}"] for j, n in enumerate(Zq.names)])
    model = {"wan": [int(w) for w in F["wan"]], "cap": args.cap, "fe": args.fe, "names": names, "center": center, "znames": Zq.names,
             "spread": spread.tolist(), "walk": {SIDES[s]: walk[s].tolist() for s in (0, 1)}}
    if args.fe:
        act = np.log(np.array([np.nanmedian(F["amt_day"][F["g"] == i] / F["adv"][F["g"] == i]) for i in range(len(F["days"]))]))
        table("日固定效应 α_d 与当日全市场活跃度 (样本股 当日成交额 / ADV 的中位) 的相关", ["段", "α 标准差", "corr(α, ln 活跃度)"],
              [[n, f"{th[init].std():.3f}", f"{np.corrcoef(th[init], act)[0, 1]:+.3f}"] for n, th in (("价差", spread), ("卖", walk[0]), ("买", walk[1]))])
        model["alpha"] = {"days": [int(d) for d in F["days"]], "spread": spread[init].tolist(), "sell": walk[0][init].tolist(), "buy": walk[1][init].tolist()}
    out = ROOT / "cost" / "data" / "model.json"
    out.write_text(json.dumps(model, ensure_ascii=False, indent=1))
    print(f"\n系数 → {out}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=("describe", "fit"))
    ap.add_argument("--days", type=int, default=None, help="只读前 N 个样本日")
    ap.add_argument("--fe", action="store_true", help="加日固定效应")
    ap.add_argument("--folds", type=int, default=5)
    ap.add_argument("--by", choices=("stock", "day"), default="stock", help="分折: 按股 / 按日连续分块")
    ap.add_argument("--cap", type=float, default=0.02, help="走簿目标封顶 (比例)")
    ap.add_argument("--rows", type=int, default=500000, help="每次拟合至多抽这么多行")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--inter", default=INTER, help="与 q 交乘的暴露 (逗号分隔; 空 = 规模弹性全市场一个)")
    args = ap.parse_args()
    F = frame(args.days)
    if args.cmd == "describe":
        describe(F)
    else:
        fit(F, args)


if __name__ == "__main__":
    main()
