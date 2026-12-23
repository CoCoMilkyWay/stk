import numpy as np, polars as pl, core, evalr
from common import CACHE
p = evalr.pool(); p4 = evalr.pool400()
s, i = np.where(core.crash_start)
ok = s >= 1
s, i = s[ok], i[ok]
inp = p[s - 1, i]; in4 = p4[s - 1, i]
mon = core.dates[s].astype('datetime64[M]').astype(int) % 12 + 1
k = core.crash_kind[s, i]
# 起跌后 10 日内是否变 ST / *ST, 是否停牌
st_after = np.array([((core.st[s0:s0 + 10, ii] > 0).any() and core.st[s0 - 1, ii] == 0) for s0, ii in zip(s, i)])
df = pl.DataFrame({'s': s, 'i': i, 'y': core.yr[s], 'm': mon, 'kind': k, 'small': inp, 'small4': in4, 'st_after': st_after,
                   'depth': [np.nanmin(core.ac[s0:s0 + 21, ii] / core.ac[s0 - 1, ii]) - 1 for s0, ii in zip(s, i)]})
df.write_parquet(f'{CACHE}/crashes.parquet')
for name, f in [('全部', pl.lit(True)), ('小盘100', pl.col('small')), ('小盘400', pl.col('small4'))]:
    x = df.filter(f)
    print(name, x.height, 'st_after', round(x['st_after'].mean(), 3), 'depth med', round(x['depth'].median(), 3), 'kind', x['kind'].value_counts().sort('kind').to_dicts())
    print('  by month', dict(zip(*x.group_by('m').len().sort('m').to_dict(as_series=False).values())))
    print('  by year', dict(zip(*x.group_by('y').len().sort('y').to_dict(as_series=False).values())))
