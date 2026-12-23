# 前向逐步选: 在一段上按池年化选因子, 另一段检验 (两折)
import numpy as np, polars as pl, cands_ext, statefx as s, warnings, sys
warnings.filterwarnings('ignore')
F = cands_ext.build()
names = list(F)
fit, test = sys.argv[1], sys.argv[2]  # '内' '外'
base = s.fast_bt()
print('基准', {p: round(base[p]['ann'], 4) for p in base})
chosen = []; M = np.zeros_like(F[names[0]])
cur = base[fit]['ann']
for step in range(20):
    best = None
    for k in names:
        if k in chosen: continue
        r = s.fast_bt(M | F[k])
        if best is None or r[fit]['ann'] > best[1][fit]['ann']:
            best = (k, r)
    if best[1][fit]["ann"] - cur < 0.001:
        break
    chosen.append(best[0]); M |= F[best[0]]; cur = best[1][fit]['ann']
    r = best[1]
    print(f'{step + 1:2d} +{best[0]:24s} {fit} {r[fit]["ann"]:.4f} | {test} {r[test]["ann"]:.4f} mdd {r[test]["mdd"]:.3f} | 全 {r["全"]["ann"]:.4f} mdd {r["全"]["mdd"]:.3f}', flush=True)
