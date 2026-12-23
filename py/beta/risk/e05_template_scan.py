# 发现: 全部公告按标题模板分组 → 每模板的事件研究 (同股同模板 20 日去重), 按样本内外一致的前瞻超额排
import re, numpy as np, polars as pl, core, events, evalr, warnings
from common import CACHE
warnings.filterwarnings('ignore')
n = events.notices()
n = n.filter(~pl.col('pageColumn').fill_null('').str.contains('调研|投资者关系'))
def norm(t):
    k = t.find('关于')
    if k >= 0: t = t[k:]
    t = re.sub(r'[0-9０-９]+', '#', t)
    t = re.sub(r'（[^）]*）|\([^)]*\)', '', t)
    t = re.sub(r'第[一二三四五六七八九十#]+次', '第N次', t)
    return t
n = n.with_columns(pl.col('title').map_elements(norm, return_dtype=pl.Utf8).alias('tm'))
cnt = n.group_by('tm').agg(pl.col('i').n_unique().alias('stocks'), pl.len().alias('cnt')).filter((pl.col('stocks') >= 20))
n = n.join(cnt.select('tm'), on='tm', how='inner')
print('templates', cnt.height, 'notices', n.height)
ev = events.dedup(n.select('i', 'b', pl.col('tm').alias('cond')))
r = evalr.tag(core.study(ev))
r.write_parquet(f'{CACHE}/r_tmpl.parquet')
