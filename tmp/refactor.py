from pathlib import Path
import re
import sys
import textwrap

root=Path('/home/chuyin/work/stk')
src=root/'cpp/src'
cm=root/'cpp/projects/main/cmake'
sys.path.insert(0,str(root/'py/cpp'))
from arch.graph import Includes, clean
from arch.rules import TEMPLATES,GENERATED

def read(p):
    return (src/p).read_text()
def write(p,t):
    f=src/p
    f.parent.mkdir(exist_ok=True,parents=True)
    if not f.exists() or f.read_text()!=t:f.write_text(t)
def edit(p,*repls):
    t=read(p)
    for a,b in repls:
        assert a in t,(p,a)
        t=t.replace(a,b)
    write(p,t)
def move(a,b):
    assert not (src/b).exists()
    (src/b).parent.mkdir(parents=True,exist_ok=True)
    (src/a).rename(src/b)
def lines(p):
    data=read(p).splitlines()
    def sl(a,b=None): return '\n'.join(data[a-1:b])
    return sl
def inc(names):
    return '\n'.join('#include '+(n if n.startswith('<') else f'"{n}"') for n in names.split())
def file(p,ns,headers,body,doc=''):
    top=(doc+'\n' if doc else '')+('#pragma once\n\n' if p.endswith(('hpp','cuh')) else '')
    write(p,top+inc(headers)+'\n\nnamespace '+ns+' {\n\n'+body.strip('\n')+'\n\n} // namespace '+ns+'\n')
def graph():
    return Includes({p.relative_to(src).as_posix():p.read_text() for p in src.rglob('*') if p.suffix in ('.hpp','.cpp','.cuh','.cu')},{n:(TEMPLATES/(n+'.in')).read_text() for n in GENERATED})
def inserts(p,headers):
    t=read(p)
    h=' '.join(h for h in headers.split() if inc(h) not in t)
    if not h:return
    i=t.index('#include ')
    write(p,t[:i]+inc(h)+'\n'+t[i:])
def replace_paths(paths):
    pat=re.compile('|'.join(re.escape(k) for k in sorted(paths,key=len,reverse=True)))
    for f in [*src.rglob('*'),root/'README',*cm.glob('*.cmake')]:
        if f.suffix not in ('.hpp','.cpp','.cuh','.cu','.cmake') and f.name!='README':continue
        t=f.read_text();u=pat.sub(lambda m:paths[m[0]],t)
        if u!=t:f.write_text(u)
def route(mapping,domain=None):
    g=graph()
    for p in sorted(g.code,key=lambda x:len(g.reach(x))):
        if domain and not domain(p):continue
        code=re.sub('^#include.*','',g.code[p],flags=re.M)
        for h,syms in mapping.items():
            if h in g.reach(p):continue
            if not re.search(r'(?<![\w])(?:'+'|'.join(syms.split())+r')\b',code):continue
            assert p not in g.reach(h),(h,p)
            inserts(p,h);g.direct[p].add(h);print(p,'+',h)
def mathadd(names,anchor='lib/factor/expr/Expr.cpp',core=False):
    f=cm/'Math.cmake';t=f.read_text();assert t.count('    '+anchor+'\n')==1
    f.write_text(t.replace('    '+anchor+'\n',''.join('    '+n+'\n' for n in names.split())+'    '+anchor+'\n'))
    if core:
        f=cm/'Sources.cmake';t=f.read_text();assert 'set(SRC_FACTOR_CORE ' in t
        f.write_text(t.replace('set(SRC_FACTOR_CORE ','set(SRC_FACTOR_CORE '+names+' '))
def outline(t,signature,qual='',defaults=()):
    start=t.index(signature+' {')
    indent=t[t.rfind('\n',0,start)+1:start];assert not indent.strip()
    stop=t.index('\n'+indent+'}',start)+len(indent)+2
    fn=textwrap.dedent(indent+t[start:stop]).removeprefix('inline ')
    if qual:fn=re.sub(r'(\w+)\(',lambda m:qual+'::'+m[0],fn,count=1)
    for d in defaults:fn=fn.replace(d,'',1)
    return t[:start]+signature.removeprefix('inline ')+';'+t[stop:],fn
def lost(before,after=None):
    g=after or graph()
    def toks(t):
        return set(re.findall(r'\b(?:std::\w+|[a-zA-Z_]\w{3,})\b',re.sub('^#include.*','',t,flags=re.M)))
    old={p:toks(t) for p,t in before.code.items()}
    new={p:toks(t) for p,t in g.code.items()}
    for p in sorted(old.keys()&new.keys()):
        if before.reach(p)==g.reach(p) and before.code[p]==g.code[p]:continue
        use=new[p]&set().union(*(old.get(h,set()) for h in before.reach(p)-{p}))
        remaining=use-set().union(*(new.get(h,set()) for h in g.reach(p)-{p}))
        if remaining:print(p,' '.join(sorted(remaining)))
def compare():
    from arch.impact import head_sources
    from collections import Counter
    raw=head_sources({'cpp/projects/main/templates/'+n+'.in':'' for n in GENERATED})
    g=graph()
    old={p[8:]:t for p,t in raw.items() if p.startswith('cpp/src/')}
    prev=Includes(old,{n:raw['cpp/projects/main/templates/'+n+'.in'] for n in GENERATED})
    def tokens(t):
        return set(re.findall(r'\b[A-Za-z_]\w{2,}\b',re.sub(r'^#include.*','',t,flags=re.M)))
    def lex(gs):
        return {p:tokens(t) for p,t in gs.code.items()}
    a,b=lex(prev),lex(g)
    def reachable(gs,lex,p):
        return set().union(*(lex.get(h,set()) for h in gs.reach(p)-{p}))
    unmatched=[]
    for p in g.code:
        if p in a:q=p
        else:
            matches=[h for h in a if h.split('/')[-1]==p.split('/')[-1]]
            if not matches:continue
            q=max(matches,key=lambda h:len(a[h]&b[p])/(len(a[h]|b[p]) or 1))
            if len(a[q]&b[p])<0.4*len(b[p]):continue
        missing=(b[p]&a[q]&reachable(prev,a,q))-reachable(g,b,p)
        if missing:unmatched.append((p,missing))
    freq=Counter(w for p,words in unmatched for w in words)
    for p,words in unmatched:
        out=sorted(w for w in words if (w[0].isupper() or w.startswith('k') or '_' in w) and not re.match('u?int[0-9]+_t|size_t|ptrdiff_t|static_cast|reinterpret_cast|std|uint|make_shared|c_str|push_back|emplace_back|to_string|make_unique',w))
        if out:print(p,' '.join(out))
    print('Other:', ' '.join(sorted(w for w in freq if w[0].islower() and not '_' in w)))
