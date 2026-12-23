# 在旧中强标题挂牌之外找增量；另排除龙虎榜换手和涨停潮，避免只重复交易类数据条件。
import json
from pathlib import Path

import numpy as np
import polars as pl

from common import CACHE, FUND, ROOT
from e23_validate import validate
from e25_audit import crash_starts, covered, mean, med
from titlelab import Lab, first, match
from wording import bank

DIR = Path(CACHE)
EXTRA = {
    '减持进行中': ('股东减持&进展|股东减持&过半|股东减持&实施情况', '未减持|届满|提前终止|完成|完毕|被动'),
    '减持收尾': ('股东减持&完毕|股东减持&完成|股东减持&届满|股东减持&结果', '未减持|被动'),
    '减持触线': ('减持&达到1%|减持&超过1%|减持&达1%|减持&低于5%|减持&达到1％|减持&超过1％', '未达到|未超过'),
    '减持初次计划': ('股东减持&预披露|股东减持&计划|股东拟减持',
               '进展|完成|届满|完毕|已实施|期限|被动|终止|结果|过半|未减持|承诺|更正|补充'),
    '监管首函': ('收到&警示函|收到&监管函|收到&监管措施|收到&监管工作函|收到&责令改正',
             '延期|回复|进展|回函|更正|整改|撤销|最近三年|最近五年|不存在|解除'),
    '正式季报': ('第一季度报告|第三季度报告', '更正|补充|延期|意见|说明|问询|摘要|英文|审计|境外|决议'),
    '正式年报摘要': ('年度报告摘要', '半年度|更新|更正|补充|修订|延期|问询|英文|境外'),
}
TESTS = {
    '冲高放量': ['减持股份', '股东减持', '减持预披露', '减持初次计划', '减持进行中', '减持收尾', '减持触线'],
    '换手新高': ['股东减持', '减持初次计划', '减持预披露', '减持进行中', '减持收尾', '减持触线',
              '原:大股东减持', '大股东预披露', '原:董监高减持', '原:控股股东减持'],
    '换手新高20': ['原:大股东减持', '大股东预披露', '减持预披露', '原:监管措施'],
    '连续放量新高': ['股东减持', '减持初次计划', '减持预披露', '减持进行中', '减持收尾', '减持触线'],
    '活跃新高': ['股东减持', '减持股份', '减持初次计划', '减持预披露'],
    '活跃期放量': ['原:监管措施', '监管首函', '警示函', '原:大股东减持', '原:控股股东减持', '原:董监高减持'],
    '短期量峰新高': ['正式年报摘要', '年度报告摘要', '正式季报', '季度报告'],
    '量价齐升': ['正式季报', '季度报告', '减持初次计划', '股东减持'],
    '上涨高换手': ['原:董监高减持', '原:控股股东减持', '原:大股东减持'],
}


def other_marks(l):
    model = json.loads((ROOT / 'output/beta/risk.json').read_text())
    pool_names = {'all': 'all', 'size.low.400.day.eq.nost.sh_main+sz_main+star+chinext.all.nowarn': 's400'}
    limits = {pool_names[p['pool']]: {n: c['release'] for n, c in zip(model['conds'], p['conds']) if c['tier'] >= 0}
              for p in model['pools'] if p['pool'] in pool_names}
    axis = {code: i for i, code in enumerate(l.a['codes'])}
    files = sorted(Path(FUND).glob('????-??/cn_stock_dragon_list.parquet'))
    q = pl.concat([pl.scan_parquet(f).select('instrument', pl.col('date').dt.date(), 'reason') for f in files],
                  how='vertical_relaxed')
    d = (q.filter(pl.col('reason').str.contains('换手率'))
         .select(pl.col('instrument').replace_strict(axis, default=-1).alias('i'), 'date')
         .filter(pl.col('i') >= 0).unique().sort(['i', 'date']).collect())
    stride = len(l.dates) + 1000
    dragon = d['i'].to_numpy() * stride + np.searchsorted(l.dates, d['date'].to_numpy())
    dragon = dragon[np.r_[True, np.diff(dragon) > 20]]
    up = (l.a['lb_entry_ok'] == 2) & (l.a['cs_valid'] > 0) & (l.a['ts_valid'] != 0)
    count = up.cumsum(0, dtype=np.int16)
    count[10:] -= count[:-10]
    i, b = np.nonzero(((count >= 4) & (l.a['ts_valid'] > 0)).T)
    tide = i * stride + b
    # 状态每隔 10 日触发，然后应用标题事件层的去重。
    tide = tide[first(tide, 9)]
    tide = tide[first(tide, 10)]
    out = {}
    for pool, release in limits.items():
        out[pool] = [(k, release[n]) for n, k in [('龙虎榜换手率', dragon), ('涨停潮', tide)] if n in release]
    return out


def context(l, b, i):
    a = l.a
    t = a['turn_day'][b, i]
    prev = b[:, None] - np.arange(1, 61)
    h = a['turn_day'][prev, i[:, None]]
    g = a['g']
    high = g[b, i] > g[prev, i[:, None]].max(1)
    peak = t > h.max(1)
    return {
        '冲高放量': (t >= .20) & (g[b, i] / g[b - 5, i] - 1 > .20),
        '换手新高': peak & (t >= .10),
        '换手新高20': (t > h[:, :20].max(1)) & (t >= .10),
        '连续放量新高': peak & (t >= .10) & (h[:, 0] >= .10),
        '活跃新高': peak & (h[:, :5].mean(1) >= .10),
        '活跃期放量': (t >= .10) & (h[:, :20].mean(1) >= .05),
        '短期量峰新高': high & (h[:, :5].max(1) >= .20),
        '量价齐升': high & (t >= .15),
        '上涨高换手': (t >= .15) & (g[b, i] > g[b - 1, i]),
    }


def run(l):
    rules = bank() | EXTRA
    names = set().union(*TESTS.values())
    hits = match(l.n, {k: rules[k] for k in names})
    flags = {p: np.load(DIR / f'{p}_title_flags.npy') for p in ['all', 's400']}
    other = other_marks(l)
    _, _, before = crash_starts(l.a)
    batches, details = [], []
    for anchor, rows in hits.items():
        b, i = l.b[rows], l.i[rows]
        a = l.a
        keep = (l.valid[rows] & l.before_open[rows] & (b >= 60) & (a['ts_valid'][b, i] > 0)
                & (a['list_age'][b - 1, i] >= 365) & (a['st_level'][b - 1, i] == 0) & (a['flt_warn'][b - 1, i] == 0))
        rows = rows[keep]
        for state, mask in context(l, l.b[rows], l.i[rows]).items():
            if anchor not in TESTS[state]:
                continue
            name = anchor + '/' + state
            ev = l.events(rows[mask])
            if len(ev) < 50:
                continue
            for pool in ['all', 's400']:
                e = l.sample(ev, pool)
                b, i = e['b'].to_numpy(), e['i'].to_numpy()
                fresh = flags[pool][b + 1, i] == 0
                if not fresh.any():
                    continue
                free = fresh.copy()
                for keys, days in other[pool]:
                    free &= ~covered(keys, i * (len(l.dates) + 1000) + b, 1 - days, 0)
                x, y = e['x20'].to_numpy(), e['post'].to_numpy()
                details.append(dict(name=name, pool=pool, original_n=len(e), original_x20=med(x),
                                    crash=mean(before[b[fresh], i[fresh]]), free_n=int(free.sum()),
                                    free_x20=med(x[free]), free_neg=mean(x[free] < 0), free_post_avg=mean(y[free]),
                                    any=rules[anchor][0], none=rules[anchor][1]))
                batches.append(e.filter(fresh).with_columns(pl.lit(name).alias('name'), pl.lit(pool).alias('pool')))
    data = pl.concat(batches)
    result = validate(data, l).join(pl.DataFrame(details, infer_schema_length=None), on=['name', 'pool'])
    result.write_csv(DIR / 'increment.csv')
    data.write_parquet(DIR / 'increment.parquet')
    print('未挂牌候选', len(result), '分池事件', len(data))


if __name__ == '__main__':
    run(Lab())
