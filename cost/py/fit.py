"""成本模型实验: 盘口样本 → 即时吃单成本的因子模型
  成本 (一侧) = 吃 Q 元的成交均价相对中间价的偏离: 买入吃卖盘 = VWAP/mid − 1, 卖出吃买盘 = 1 − VWAP/mid; 全簿吃不完的余额按涨跌停价成交

  python cost/py/fit.py describe [--days N]
      分桶描述: 价格 / 流通市值 / 时段 / 板块 × 价差跳数 / 半价差 / 各金额吃单成本
  python cost/py/fit.py fit [--days N] [--test 年] [--cap 0.02] [--rows 500000] [--seed 1]
      留出最后一年 (或 --test 指定年) 作样本外: 其余年拟合 → 留出年报表 (基线: 固定千 1 / 一跳下限 / 只半价差; 上限参照: 同股同日 / 同股他日的实际均值)
      + 分桶校准; 再以全部样本拟合 → cost/data/model.json
  python3.11 跑 (numpy / pyarrow 版本见 requirements.txt); 大矩阵乘法 OPENBLAS_NUM_THREADS=16 即可, 线程再多只涨系统态

模型 (价位 tick = 0.01 元; Q_k = 金额网格第 k 段):
  c_s(Q_k) = h + e_s,k
  h      = tick / (2·mid) · n        n = 价差跳数 ≥ 1,  E[n − 1 | x] = exp(x·β)           两侧共用; 预测时 mid 以 px 代
  e_s,k  = 超出半价差的走簿成本 ≥ 0  E[e_s,k | x] = exp(x·γ_s,k)                          逐侧逐金额段一套
  各式都是对数链接的泊松伪极大似然 (PPML): 目标可为 0, 估的是条件均值 (账上扣的是均值); h / e 各封顶 cap (同目标)
  预测沿金额网格取累计最大 (成本随 Q 不降); 网格间的 Q 按 ln Q 线性插值
  盘口 (mid / 价差 / 走簿) 只作目标; 暴露 x 只取实盘可得的日线 + 当日分钟 K, 全部在 T 时刻事前可知, 见 design()
"""

import argparse
import json

import numpy as np

from data import BOARDS, ROOT, TICK, Bars, Panel, asset_codes, board_of, load_samples

TOD = (("09:30", 34200), ("09:35", 34500), ("10:00", 36000), ("10:30", 37800), ("11:00", 39600),
       ("13:00", 46800), ("13:30", 48600), ("14:00", 50400), ("14:30", 52200))  # 只作分桶
SIDES = ("sell", "buy")  # 下标同 Record: 0 = 卖出吃买盘, 1 = 买入吃卖盘
FIXED = 1e-3  # 现行固定冲击 (Fee::impact)
PRICE_EDGES = (0, 3, 5, 10, 20, 50, 100, np.inf)
MCAP_EDGES = (0, 20, 50, 100, 300, 1000, np.inf)  # 亿
SHOW_WAN = (1, 5, 30, 100)
SQUARE = ("lp",)  # 中心化平方
WINSOR = (0.001, 0.999)  # 连续暴露的缩尾分位 (拟合样本): 外推不出 exp 的爆值


# ---------------------------------------------------------------- 样本 → 目标 + 事前量

def frame(days):
    rec, wan = load_samples(days)
    flags = rec["flags"]
    codes = asset_codes()
    board = np.array([board_of(c) for c in codes])[rec["asset"]]
    ex = Panel(np.unique(rec["date"])).exposures(rec["date"], rec["asset"])
    ex.update({"now_" + k: v for k, v in Bars(rec["date"], rec["asset"]).at(rec["date"], rec["asset"], rec["clock"]).items()})
    print(f"样本 {len(rec)} 条 / {len(np.unique(rec['date']))} 天 / {len(np.unique(rec['asset']))} 只")
    print(f"  无盘口 {np.mean(flags == 0):.2%}  单边 (封板) {np.mean((flags == 1) | (flags == 2)):.2%}  "
          f"日频缺 (次新 / 停牌后) {np.mean(~np.isfinite(ex['adv'])):.2%}")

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
    for k in ("adv", "fmcap", "ats", "hl", "amt1"):
        ok &= np.isfinite(ex[k]) & (ex[k] > 0)
    ok &= np.isfinite(ex["now_px"])
    print(f"  建模用 {ok.sum()} 条 ({ok.mean():.2%})")

    F = {k: v[ok] for k, v in ex.items()}
    F.update(date=rec["date"][ok], asset=rec["asset"][ok], clock=rec["clock"][ok], board=board[ok], mid=mid[ok],
             n_tick=n_tick[ok], h=h[ok], c=c[ok], wan=wan)
    F["tod"] = np.searchsorted([t for _, t in TOD], F["clock"], side="right") - 1
    F["days"], F["g"] = np.unique(F["date"], return_inverse=True)
    return F


def design(F):
    """事前暴露 X (行 = 样本, float32; 首列常数) + 变换参数 trans (缩尾界 / 平方项的中心: 实盘复现同一 X)"""
    px = F["now_px"]
    with np.errstate(invalid="ignore", divide="ignore"):
        rday = np.log(px / F["pre_close"]) * 100.0  # 今日至此涨跌 (%)
    cols = {
        "lp": np.log(px),  # 最新价 (价位离散: 一跳的相对大小)
        "ladv": np.log(F["adv"] / 1e8),  # 前 20 日均成交额 (亿): 流动性水平
        "lhl": np.log(F["hl"]),  # 前 20 日均日内高低幅: 波动
        "lats": np.log(F["ats"] / 1e4),  # 前 20 日笔均成交额 (万)
        "lamt1": np.log(F["amt1"] / F["adv"]),  # 前一日成交额 / ADV
        "lhl1m": np.log(np.nan_to_num(F["now_hl"], nan=0.0) * px / TICK + 0.5),  # 近 30 根分钟 K 高低幅 (跳)
        "hl_na": ~np.isfinite(F["now_hl"]),  # 近 30 根无成交
        "rday": rday,
        "absrday": np.abs(rday),
        "m_ret1": F["m_ret1"] * 100.0,  # 前一日全市场中位收益 (%)
    }
    for k, v in cols.items():
        assert np.isfinite(v).all(), f"暴露 {k} 有非有限值"
    bound = {k: np.quantile(v, WINSOR).tolist() for k, v in cols.items() if v.dtype != bool}
    for k, (lo, hi) in bound.items():
        cols[k] = np.clip(cols[k], lo, hi)
    trans = {"bound": bound, "center": {k: float(np.median(cols[k])) for k in SQUARE}}
    for k, m in trans["center"].items():
        cols[k + "²"] = (cols[k] - m) ** 2
    names = ["const"] + list(cols)
    X = np.column_stack([np.ones(len(px), np.float32)] + [np.asarray(v, np.float32) for v in cols.values()])
    return X, names, trans


# ---------------------------------------------------------------- PPML

def ppml(B, y, iters=60, tol=1e-8):
    """E[y] = exp(B·θ) 的泊松伪极大似然 (Newton, 泊松下 Fisher 信息即 Hessian); B 首列常数, 初值置 ln ȳ"""
    K = B.shape[1]
    th = np.zeros(K)
    th[0] = np.log(max(y.mean(), 1e-12))
    for _ in range(iters):
        mu = np.exp(np.clip(B @ th, -50, 30))
        H = (B * mu[:, None]).T @ B
        step = np.linalg.solve(H + 1e-10 * np.trace(H) / K * np.eye(K), B.T @ (y - mu))
        m = np.abs(step).max()
        th += step * min(1.0, 2.0 / m) if m > 0 else 0.0
        if m < tol:
            break
    return th


def train(F, X, rows):
    """→ (β (K,), γ (2 侧, A 段, K))"""
    B = X[rows].astype(np.float64)
    return ppml(B, F["n_tick"][rows] - 1.0), np.array([[ppml(B, F["e"][rows, s, k]) for k in range(F["e"].shape[2])] for s in (0, 1)])


def predict(F, X, rows, model, cap):
    """→ (ĥ (n,), ê (n, 2, A)); h / e 各封顶 cap, 总成本沿金额取累计最大"""
    spread, walk = model
    B = X[rows].astype(np.float64)
    h = np.minimum(TICK / (2.0 * F["now_px"][rows]) * (1.0 + np.exp(np.clip(B @ spread, -50, 30))), cap)
    e = np.minimum(np.exp(np.clip(B @ walk.reshape(-1, walk.shape[2]).T, -50, 30)).reshape(len(rows), *walk.shape[:2]), cap)
    c = np.maximum.accumulate(h[:, None, None] + e, axis=2)
    return h, c - h[:, None, None]


# ---------------------------------------------------------------- 报表

def take(F, rows):
    """F 的行子集 (逐样本数组取行, 其余原样)"""
    n = len(F["h"])
    return {k: v[rows] if isinstance(v, np.ndarray) and len(v) == n else v for k, v in F.items()}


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
    floor = TICK / (2.0 * F["now_px"])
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
    X, names, trans = design(F)
    year = F["date"] // 10000
    test = args.test or int(year.max())
    assert (year < test).any() and (year == test).any(), f"留出年 {test} 须有样本, 且之前有拟合年"
    rng = np.random.default_rng(args.seed)
    sub = lambda idx: np.sort(rng.choice(idx, min(len(idx), args.rows), replace=False))
    tr, te = sub(np.nonzero(year < test)[0]), np.nonzero(year == test)[0]
    print(f"  暴露 {X.shape[1]} 列; 拟合 {tr.size} 行 (< {test} 年), 留出 {te.size} 行 ({test} 年)")
    model = train(F, X, tr)
    r2 = lambda rows, h, e: np.mean([metrics(F["h"][rows] + F["e"][rows, s, k], h + e[:, s, k])[2] for s in (0, 1) for k in range(e.shape[2])])
    print(f"  拟合内 R² 均 {r2(tr, *predict(F, X, tr, model, args.cap)):.3f} (对照下方留出年 R² 均看过拟合)")
    report(take(F, te), *predict(F, X, te, model, args.cap))

    spread, walk = train(F, X, sub(np.arange(len(year))))
    wan = [int(w) for w in F["wan"]]
    show = [wan.index(w) for w in SHOW_WAN if w in wan]
    table("系数 (全样本)", ["暴露", "价差 β"] + [f"{'卖' if s == 0 else '买'}{wan[k]}w γ" for s in (0, 1) for k in show],
          [[n, f"{spread[i]:+.4f}"] + [f"{walk[s, k, i]:+.4f}" for s in (0, 1) for k in show] for i, n in enumerate(names)])
    out = ROOT / "cost" / "data" / "model.json"
    out.write_text(json.dumps({"wan": wan, "cap": args.cap, "names": names, "trans": trans,
                               "spread": spread.tolist(), "walk": {SIDES[s]: walk[s].tolist() for s in (0, 1)}}, ensure_ascii=False, indent=1))
    print(f"\n系数 → {out}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=("describe", "fit"))
    ap.add_argument("--days", type=int, default=None, help="只读前 N 个样本日")
    ap.add_argument("--test", type=int, default=None, help="留出年 (默认样本里最后一年)")
    ap.add_argument("--cap", type=float, default=0.02, help="半价差 / 走簿目标封顶 (比例)")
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
