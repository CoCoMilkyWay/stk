# 公告: 各月 announcement → (code, d, minute, title, url, col) 缓存 cache/notices.parquet
import os, re, polars as pl
from panel import FUND, months
from common import CACHE
OUT = f'{CACHE}/notices.parquet'

def axis_code(sec):
    for c in (sec or '').split(','):
        c = c.strip()
        if re.fullmatch(r'\d{6}', c):
            if c[0] == '6': return c + '.SH'
            if c[0] in '03': return c + '.SZ'
    return None

def build():
    fs = [f'{FUND}/{m}/announcement.parquet' for m in months() if os.path.exists(f'{FUND}/{m}/announcement.parquet')]
    df = pl.concat([pl.read_parquet(f, columns=['secCode','announcementTitle','announcementTime','adjunctUrl','columnId','pageColumn']) for f in fs], how='vertical_relaxed')
    df = df.with_columns(pl.col('secCode').map_elements(axis_code, return_dtype=pl.Utf8).alias('code'))
    df = df.filter(pl.col('code').is_not_null())
    t = pl.col('announcementTime')  # 北京墙钟 (同 lib/base/file/Parquet minute_of_day); 0 点 = 只有日期 (巨潮把当晚披露的记在次日 0 点)
    df = df.with_columns(t.dt.date().alias('d'), (t.dt.hour().cast(pl.Int32) * 60 + t.dt.minute().cast(pl.Int32)).alias('minute'))
    df = df.select('code', 'd', 'minute', pl.col('announcementTitle').alias('title'), pl.col('adjunctUrl').alias('url'), 'pageColumn').unique(['code','d','title'])
    df.write_parquet(OUT)
    print(df.height, df['minute'].value_counts().sort('count', descending=True).head(5))

if __name__ == '__main__':
    build()
