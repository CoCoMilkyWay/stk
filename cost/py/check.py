"""成本模型的稳健性检查 (同 fit.py 的模型与暴露)
  python3.11 cost/py/check.py [--rows 300000] [--seed 1]
  过拟合: 学习曲线 (训练行数 × 训练内 / 样本外指标; 测试 = 留出的 1/3 股)
  年漂移: 逐年拟合 → 跨年互测矩阵 (行 = 训练年, 列 = 测试年) + 主要系数逐年对比; 噪声尺 = 同年两半股各拟合一次的系数差
"""

import argparse

import numpy as np

from fit import QGrid, design, frame, predict, train

KEY = ("lp", "lmcap", "ladv", "lvol", "lats", "lilliq", "lhl", "lact", "lrv", "lhl1m", "m_ret1", "m_retT", "t09:30", "t14:30", "star", "chinext")


def score(F, rows, h, e):
    """各金额档两侧平均: 偏 (预测均值 / 实际均值), R², MAE (bp)"""
    Y = F["h"][rows, None, None] + F["e"][rows]
    P = h[:, None, None] + e
    bias = P.mean(0) / Y.mean(0)
    r2 = 1.0 - ((P - Y) ** 2).sum(0) / ((Y - Y.mean(0)) ** 2).sum(0)
    return bias.mean(), np.abs(bias - 1.0).mean(), r2.mean(), np.abs(P - Y).mean() * 1e4


def fmt(s):
    return f"偏 {s[0]:.3f} |偏−1| {s[1]:.3f} R² {s[2]:.3f} MAE {s[3]:5.2f}bp"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=300000)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--cap", type=float, default=0.02)
    ap.add_argument("--inter", default="lp,lp²,lmcap,ladv,lvol,lact,lats,lrv,lhl1m,trd1m,star,chinext,t09:30,t09:35,t13:30,t14:00,t14:30")
    args = ap.parse_args()
    F = frame(None)
    F["e"] = np.clip(F["c"] - F["h"][:, None, None], 0.0, args.cap)
    X, names, init, _ = design(F, False)
    Zq = QGrid(F, names, args.inter.split(","))
    rng = np.random.default_rng(args.seed)
    assets = np.unique(F["asset"])
    half = dict(zip(assets, rng.permutation(len(assets)) % 3))
    part = np.array([half[a] for a in F["asset"]])  # 0 / 1 = 两半训练股, 2 = 留出测试股
    pick = lambda idx, n: np.sort(rng.choice(idx, min(len(idx), n), replace=False))
    kB = X.shape[1]
    print(f"\n参数: 自变量 {kB} 列 (半价差段 {kB} 个), 走簿段每侧 {kB + len(Zq.names)} 个 (规模基 + 交乘 {len(Zq.names)})")

    # ---- 过拟合: 学习曲线
    print("\n== 学习曲线 (训练股 = 2/3, 测试股 = 留出 1/3)")
    test = pick(np.nonzero(part == 2)[0], 600000)
    for n in (20000, 60000, 200000, args.rows, 3 * args.rows):
        tr = pick(np.nonzero(part != 2)[0], n)
        m = train(F, X, Zq, tr, init)
        print(f"  训练 {n:8d} 行  训练内: {fmt(score(F, tr, *predict(F, X, Zq, tr, m)))}")
        print(f"  {'':15s}  样本外: {fmt(score(F, test, *predict(F, X, Zq, test, m)))}")

    # ---- 年漂移
    year = F["date"] // 10000
    years = np.unique(year)
    print("\n== 各年样本", {int(y): int((year == y).sum()) for y in years})
    models, halves = {}, {}
    for y in years:
        models[y] = train(F, X, Zq, pick(np.nonzero((year == y) & (part != 2))[0], args.rows), init)
        halves[y] = [train(F, X, Zq, pick(np.nonzero((year == y) & (part == p))[0], args.rows), init) for p in (0, 1)]
        print(f"  {y} 拟合完")
    for j, title in ((2, "R²"), (0, "偏 (预测均值 / 实际均值)"), (3, "MAE bp")):
        print(f"\n== 跨年互测 · {title} (行 = 训练年, 列 = 测试年; 测试 = 留出股)")
        print("        " + "".join(f"{int(y):>9d}" for y in years))
        for a in years:
            cells = []
            for b in years:
                rows = np.nonzero((year == b) & (part == 2))[0]
                cells.append(score(F, rows, *predict(F, X, Zq, rows, models[a]))[j])
            print(f"  {int(a)}" + "".join(f"{c:9.3f}" for c in cells))

    for seg, get in (("半价差 β", lambda m: m[0]), ("买 走簿 γ", lambda m: m[1][1])):
        print(f"\n== 系数逐年 · {seg} (噪声尺 = 同年两半股系数差的绝对值, 各年平均)")
        print(f"  {'暴露':10s}" + "".join(f"{int(y):>9d}" for y in years) + f"{'噪声尺':>9s}{'年间极差/噪声':>12s}")
        for k in KEY:
            if k not in names:
                continue
            i = names.index(k)
            v = np.array([get(models[y])[i] for y in years])
            noise = np.mean([abs(get(halves[y][0])[i] - get(halves[y][1])[i]) for y in years])
            print(f"  {k:10s}" + "".join(f"{x:+9.3f}" for x in v) + f"{noise:9.3f}{np.ptp(v) / max(noise, 1e-9):12.1f}")


if __name__ == "__main__":
    main()
