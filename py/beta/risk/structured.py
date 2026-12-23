# 结构化事件: 业绩预告 / 快报 / 股东户数 / 龙虎榜 / 融资 / 预约披露
import os, numpy as np, polars as pl, core, events
from panel import FUND, months
NUM = {'p_change_min', 'p_change_max', 'net_profit_min', 'net_profit_max', 'last_parent_net', 'revenue', 'n_income', 'yoy_net_profit', 'total_hldr_eqy_exc_min_int',
       'total_shareholder', 'total_shareholder_chg', 'net_buy_amount', 'net_buy_ratio', 'price_change'}
def load(table, cols):
    fs = [f'{FUND}/{m}/{table}.parquet' for m in months() if os.path.exists(f'{FUND}/{m}/{table}.parquet')]
    def one(f):
        d = pl.read_parquet(f, columns=cols)
        return d.with_columns([pl.col(c).cast(pl.Float64, strict=False) for c in cols if c in NUM])
    return pl.concat([one(f) for f in fs], how='vertical_relaxed')

def with_ib(df, code='ts_code', date='ann_date', minute=900):
    df = df.with_columns(pl.col(code).replace_strict(core.code_ix, default=-1).alias('i')).filter(pl.col('i') >= 0)
    d = df[date]
    if d.dtype == pl.Utf8:
        d = d.str.strptime(pl.Date, '%Y%m%d', strict=False)
    else:
        d = d.cast(pl.Date)
    df = df.with_columns(d.alias('d')).filter(pl.col('d').is_not_null())
    b = core.reaction(df['d'].to_numpy(), np.full(df.height, minute))
    return df.with_columns(pl.Series('b', b))

def forecast_events():
    f = load('forecast', ['ts_code', 'ann_date', 'end_date', 'type', 'p_change_min', 'p_change_max', 'net_profit_min', 'net_profit_max', 'last_parent_net', 'first_ann_date'])
    f = with_ib(f)
    f = f.with_columns(pl.col('end_date').str.slice(4, 4).alias('mmdd'))
    out = []
    for t in ['首亏', '续亏', '预减', '略减', '扭亏', '预增', '略增', '续盈', '不确定']:
        out.append(f.filter(pl.col('type') == t).with_columns(pl.lit('预告' + t).alias('cond')))
    out.append(f.filter(pl.col('type').is_in(['首亏', '续亏']) & (pl.col('mmdd') == '1231')).with_columns(pl.lit('年报预亏').alias('cond')))
    out.append(f.filter(pl.col('type').is_in(['首亏', '续亏']) & (pl.col('net_profit_min') < -1e9)).with_columns(pl.lit('预亏>10亿').alias('cond')))
    out.append(f.filter((pl.col('net_profit_min') < 0) & (pl.col('net_profit_min').abs() > 0.5 * pl.col('net_profit_min').abs().max().over('ts_code') * 0 + 0) & pl.col('type').is_in(['首亏'])).with_columns(pl.lit('首亏_dummy').alias('cond')))
    out.append(f.filter(pl.col('first_ann_date').is_not_null() & (pl.col('first_ann_date') != pl.col('ann_date'))).with_columns(pl.lit('预告修正').alias('cond')))
    return pl.concat([x.select('i', 'b', 'cond') for x in out])

def express_events():
    e = load('express', ['ts_code', 'ann_date', 'end_date', 'revenue', 'n_income', 'yoy_net_profit', 'total_hldr_eqy_exc_min_int'])
    e = with_ib(e).with_columns(pl.col('end_date').str.slice(4, 4).alias('mmdd'))
    out = [
        e.filter((pl.col('n_income') < 0) & (pl.col('yoy_net_profit') > 0)).with_columns(pl.lit('快报转亏').alias('cond')),
        e.filter((pl.col('n_income') < 0) & (pl.col('yoy_net_profit') <= 0)).with_columns(pl.lit('快报续亏').alias('cond')),
        e.filter((pl.col('n_income') < 0) & (pl.col('revenue') < 1e8) & (pl.col('mmdd') == '1231')).with_columns(pl.lit('快报营收<1亿亏').alias('cond')),
        e.filter((pl.col('n_income') < 0) & (pl.col('revenue') >= 1e8) & (pl.col('revenue') < 3e8) & (pl.col('mmdd') == '1231')).with_columns(pl.lit('快报营收1-3亿亏').alias('cond')),
        e.filter(pl.col('total_hldr_eqy_exc_min_int') < 0).with_columns(pl.lit('快报净资产<0').alias('cond')),
    ]
    return pl.concat([x.select('i', 'b', 'cond') for x in out])

def holder_events():
    h = load('cn_stock_shareholder', ['publish_date', 'instrument', 'end_date', 'total_shareholder', 'total_shareholder_chg'])
    h = with_ib(h, 'instrument', 'publish_date').sort(['i', 'end_date', 'publish_date']).unique(['i', 'end_date'], keep='first').sort(['i', 'end_date'])
    h = h.with_columns((pl.col('total_shareholder') / pl.col('total_shareholder').shift(1).over('i') - 1).alias('chg'))
    out = [h.filter(pl.col('chg') >= 0.3).with_columns(pl.lit('户数+30%').alias('cond')),
           h.filter(pl.col('chg') >= 0.15).with_columns(pl.lit('户数+15%').alias('cond')),
           h.filter(pl.col('chg') <= -0.2).with_columns(pl.lit('户数-20%').alias('cond'))]
    return pl.concat([x.select('i', 'b', 'cond') for x in out])

def dragon_events():
    g = load('cn_stock_dragon_list', ['date', 'instrument', 'reason', 'net_buy_amount', 'net_buy_ratio', 'price_change'])
    g = with_ib(g, 'instrument', 'date')
    out = [g.filter(pl.col('reason').str.contains('跌幅偏离')).with_columns(pl.lit('龙虎榜跌幅偏离').alias('cond')),
           g.filter(pl.col('reason').str.contains('涨幅偏离')).with_columns(pl.lit('龙虎榜涨幅偏离').alias('cond')),
           g.filter(pl.col('reason').str.contains('连续三个交易日内.*涨幅')).with_columns(pl.lit('龙虎榜3日涨幅').alias('cond')),
           g.filter(pl.col('reason').str.contains('换手率')).with_columns(pl.lit('龙虎榜换手率').alias('cond')),
           g.filter(pl.col('net_buy_ratio') < -0.1).with_columns(pl.lit('龙虎榜净卖>10%').alias('cond'))]
    return pl.concat([x.select('i', 'b', 'cond') for x in out])

def disclosure_events():
    d = load('disclosure', ['ts_code', 'ann_date', 'end_date', 'pre_date'])
    d = d.filter(pl.col('end_date').str.slice(4, 4) == '1231').filter(pl.col('pre_date').is_not_null())
    d = d.with_columns(pl.col('pre_date').str.slice(4, 4).alias('pmd'))
    d = with_ib(d)
    d = d.sort(['i', 'end_date', 'ann_date'])
    d = d.with_columns(pl.col('pre_date').shift(1).over(['i', 'end_date']).alias('prev'))
    out = [d.filter(pl.col('prev').is_not_null() & (pl.col('pre_date') > pl.col('prev'))).with_columns(pl.lit('年报预约推迟').alias('cond')),
           d.filter(pl.col('prev').is_not_null() & (pl.col('pre_date') > pl.col('prev')) & (pl.col('pmd') >= '0425')).with_columns(pl.lit('年报推迟到4/25后').alias('cond')),
           d.filter(pl.col('prev').is_null() & (pl.col('pmd') >= '0428')).with_columns(pl.lit('年报首约4/28后').alias('cond'))]
    return pl.concat([x.select('i', 'b', 'cond') for x in out])

def all_events():
    return pl.concat([forecast_events(), express_events(), holder_events(), dragon_events(), disclosure_events()])
