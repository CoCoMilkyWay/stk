"""成本模型的稳健性检查 (同 fit.py 的模型与暴露)
  python3.11 cost/py/check.py [--rows 300000] [--cap 0.02] [--seed 1]
  过拟合: 学习曲线 (训练行数 × 拟合内 / 留出年指标; 拟合 = 最后一年之前, 留出 = 最后一年)
  年漂移: 逐年拟合 → 跨年互测矩阵 (行 = 拟合年, 列 = 测试年; 对角 = 同年他股)
"""

import argparse

import numpy as np

from fit import design, frame, predict, train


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
    ap.add_argument("--cap", type=float, default=0.02)
    ap.add_argument("--seed", type=int, default=1)
    args = ap.parse_args()
    F = frame(None)
    F["e"] = np.clip(F["c"] - F["h"][:, None, None], 0.0, args.cap)
    X, names, _ = design(F)
    rng = np.random.default_rng(args.seed)
    pick = lambda idx, n: np.sort(rng.choice(idx, min(len(idx), n), replace=False))
    year = F["date"] // 10000
    years = np.unique(year)
    print(f"\n暴露 {X.shape[1]} 列; 各年样本", {int(y): int((year == y).sum()) for y in years}, flush=True)

    print(f"\n== 学习曲线 (拟合 < {years[-1]} 年, 留出 {years[-1]} 年)")
    test = pick(np.nonzero(year == years[-1])[0], 500000)
    for n in (5000, 20000, 60000, 200000, args.rows):
        tr = pick(np.nonzero(year < years[-1])[0], n)
        m = train(F, X, tr)
        print(f"  拟合 {n:7d} 行  拟合内: {fmt(score(F, tr, *predict(F, X, tr, m, args.cap)))}")
        print(f"  {'':14s}  留出年: {fmt(score(F, test, *predict(F, X, test, m, args.cap)))}", flush=True)

    assets = np.unique(F["asset"])
    half = dict(zip(assets, rng.permutation(len(assets)) % 2))
    part = np.array([half[a] for a in F["asset"]])  # 0 = 拟合股, 1 = 测试股 (对角格不与拟合股重叠)
    models = {y: train(F, X, pick(np.nonzero((year == y) & (part == 0))[0], args.rows)) for y in years}
    for j, title in ((2, "R²"), (0, "偏 (预测均值 / 实际均值)"), (3, "MAE bp")):
        print(f"\n== 跨年互测 · {title} (行 = 拟合年, 列 = 测试年; 测试 = 另一半股)")
        print("        " + "".join(f"{int(y):>9d}" for y in years))
        for a in years:
            cells = [score(F, rows, *predict(F, X, rows, models[a], args.cap))[j] for b in years for rows in [np.nonzero((year == b) & (part == 1))[0]]]
            print(f"  {int(a)}" + "".join(f"{c:9.3f}" for c in cells), flush=True)


if __name__ == "__main__":
    main()
