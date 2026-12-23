# 条件表 (cpp/src/beta/engine/risk/Cond.hpp) 的 Python 镜像: 解析标题条件 + 关键词规则 (同 lib/base/text/Keys.hpp: 备选以 '|' 分隔, 备选内以 '&' 连的词皆含)
import re
import polars as pl
from common import COND

def parse(path=COND, *, include_joint=False):
    """默认只取纯标题条件。联合条件的标题只是初筛，不能当成事件或原规则挂牌。"""
    src = open(path).read()
    body = src[src.index('kConds[] = {'):src.index('// clang-format on', src.index('kConds[] = {'))]
    joint_hold = int(re.search(r'kJointHold = (\d+);', src).group(1))
    out = []
    for m in re.finditer(r'\{("(?:[^"\\]|\\.)*"(?:\s*,\s*"(?:[^"\\]|\\.)*")*)\s*(?:,\s*Fact::\w+(?:,\s*(\d+|kJointHold))?(?:,\s*Gate::(\w+))?)?\}', body):
        lits = re.findall(r'"((?:[^"\\]|\\.)*)"', m.group(1))
        if len(lits) == 7 and lits[3] and (include_joint or not m.group(3)):
            hold = joint_hold if m.group(2) == 'kJointHold' else int(m.group(2) or 20)
            out.append(dict(name=lits[0], group=lits[1], any=lits[3], none=lits[4], yes=lits[5], no=lits[6], hold=hold, gate=m.group(3)))
    if include_joint:
        assert sum(bool(c['gate']) for c in out) == body.count('Gate::')
    return out

def alts(keys):
    return [a.split('&') for a in keys.split('|')] if keys else []

def has(s, keys):
    return any(all(w in s for w in a) for a in alts(keys))

def hit(s, c):
    return has(s, c['any']) and not has(s, c['none'])

def expr(keys, col='title'):
    """polars 版 has (整列一次)"""
    e = None
    for alt in alts(keys):
        a = None
        for w in alt:
            x = pl.col(col).str.contains(w, literal=True)
            a = x if a is None else a & x
        e = a if e is None else e | a
    return pl.lit(False) if e is None else e
