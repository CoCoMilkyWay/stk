import re
from pathlib import Path
from arch.graph import Includes
from arch.impact import head_sources
from arch.layout import code_files, rel
from arch.rules import GENERATED, TEMPLATES

texts = {rel(p): p.read_text() for p in code_files()}
templates = {name: (TEMPLATES / f"{name}.in").read_text() for name in GENERATED}
before = {p.removeprefix("cpp/src/"): t for p,t in head_sources({'cpp/src/'+r:t for r,t in texts.items()}).items() if p.startswith('cpp/src/')}
prev,cur = Includes(before,templates), Includes(texts,templates)
tokens = lambda s: set(re.findall(r'\b[a-zA-Z_]\w+\b',re.sub(r'#include .*','',s)))
words = {p:tokens(s) for p,s in prev.code.items()}
names = {}
for p,s in cur.code.items():
    names[p] = set(re.findall(r'\b(?:struct|class|enum|using|concept|namespace|define)\s+(\w+)',s))
    names[p].update(re.findall(r'\b(?:k[A-Z]\w+|[A-Z_]{4,})\b',s))
    names[p].update(re.findall(r'^(?:inline |constexpr |static )*(?:[\w:<>]+[ &*]+)(\w+)\(',s,re.M))
for p in sorted(cur.code.keys() & prev.code.keys()):
    left=prev.reach(p)-cur.reach(p)
    if not left: continue
    used = tokens(cur.code[p])
    for q in sorted(left):
        if q not in names: continue
        miss=(used & names[q])-set().union(*(names.get(x,set()) for x in cur.reach(p)-{p}))
        if miss: print(p,Path(q).stem, *sorted(miss))
