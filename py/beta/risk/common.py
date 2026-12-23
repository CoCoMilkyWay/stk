# 研究环境的路径: 源数据 = output/data/fund (只读) · 条件表 = cpp/src/beta/engine/risk/Cond.hpp (只读) · 缓存 = 本目录 cache/ (gitignore; 整删可重建)
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
FUND = str(ROOT / 'output' / 'data' / 'fund')
COND = str(ROOT / 'cpp' / 'src' / 'beta' / 'engine' / 'risk' / 'Cond.hpp')
CACHE = str(Path(__file__).resolve().parent / 'cache')
os.makedirs(CACHE, exist_ok=True)
