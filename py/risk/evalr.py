# 评估: 事件 → study → 全市场 / 小盘池 × 全期 / 样本内 / 样本外 的汇总
import numpy as np, polars as pl, core
SPLIT = 2021
POOL = None
def pool():
    global POOL
    if POOL is None:
        POOL = core.small_pool(100)
    return POOL
POOL400 = None
def pool400():
    global POOL400
    if POOL400 is None:
        POOL400 = core.small_pool(400)
    return POOL400

def tag(r):
    i = r['i'].to_numpy(); b = r['b'].to_numpy()
    return r.with_columns(pl.Series('small', pool()[b, i]), pl.Series('small4', pool400()[b, i]))

def table(r, key='cond', min_n=0):
    def agg(df, sfx):
        return core.summarize(df, key).rename({c: c + sfx for c in ['n','o1','g5','g20','g20m','g60','g20q25','net','crash','sell1']})
    full = agg(r, '')
    ins = agg(r.filter(pl.col('y') < SPLIT), '_in').select(key, 'n_in', 'g20_in', 'g20m_in')
    out = agg(r.filter(pl.col('y') >= SPLIT), '_out').select(key, 'n_out', 'g20_out', 'g20m_out')
    t = full.join(ins, on=key, how='left').join(out, on=key, how='left')
    return t.filter(pl.col('n') >= min_n).sort('g20m')

def base_rates():
    m = core.listed[:-21]
    allr = core.crash_within(np.arange(core.D - 21)[:, None], np.arange(core.N)[None, :])
    p = pool()[:-21]
    return float(allr[m].mean()), float(allr[p].mean())

def show(t, cols=None, n=200):
    cols = cols or ['cond','n','n_in','n_out','o1','g5','g20','g20m','g20_in','g20_out','g20m_in','g20m_out','g60','g20q25','net','crash','sell1']
    cols = [c for c in cols if c in t.columns]
    with pl.Config(tbl_rows=n, tbl_cols=40, tbl_width_chars=400, fmt_str_lengths=20, float_precision=3):
        print(t.select(cols))
