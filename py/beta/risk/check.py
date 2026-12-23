# 条件表的核: 标题条件的正反例 (同 Cond.hpp 编译期核) + 可选对全部公告标题的命中 / 被挡统计
#   python py/beta/risk/check.py              只核正反例
#   python py/beta/risk/check.py all | 名…    另对 cache/notices.parquet 的标题统计命中 / 被挡 + 高频模板 + 抽样
import re, sys, random, collections
import polars as pl
from common import CACHE
from conds import parse, hit, has, expr

conds = parse(include_joint=True)
bad = 0
for c in conds:
    for y in c['yes'].split('|'):
        if not hit(y, c): print('正例未中', c['name'], y); bad += 1
    for n in (c['no'].split('|') if c['no'] else []):
        if hit(n, c): print('反例中了', c['name'], n); bad += 1
print('标题条件', len(conds), '不符', bad)
if len(sys.argv) > 1:
    want = {c['name'] for c in conds} if sys.argv[1] == 'all' else set(sys.argv[1:])
    titles = pl.read_parquet(f'{CACHE}/notices.parquet', columns=['title'])
    norm = lambda t: re.sub(r'^.*?关于', '关于', re.sub(r'[0-9０-９]+', '#', t))
    for c in conds:
        if c['name'] not in want: continue
        hs = titles.filter(expr(c['any']) & ~expr(c['none']))['title'].to_list()
        nb = titles.filter(expr(c['any']) & expr(c['none'])).height
        label = '标题初筛 (未判行情或前序)' if c['gate'] else '命中'
        print(f"\n=== {c['name']}  {label} {len(hs)}  被挡 {nb}")
        for t, n in collections.Counter(map(norm, hs)).most_common(12): print(f'  {n:6d} {t[:90]}')
        random.seed(1)
        for t in random.sample(hs, min(6, len(hs))): print('   ~', t[:100])
