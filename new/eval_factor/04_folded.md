(已折叠, 只留结论)
- [#14] eval_factor(name=amt_rev_v3, name_cn=额反转3, expr=CsRank(TsMeanRoll(bar.5m.amt_todz_5d, d)), note=相对 amt_rev_v2 把 5 行均值换成搜窗长…): amt_rev_v3 `CsRank(TsMeanRoll(bar.5m.amt_todz_5d, d))` · 相对 amt_rev_v2 把 5 行均值换成搜窗长, 检验更长平滑能否稳住午后分层 → 3 个权重, 最佳 中位 mono 0.6120 · 全期 mono 0.874 · 每期毛多空 +6.12bp · 每期净多空 +2.40bp · 年换手 42 倍

(已折叠, 只留结论)
- [#15] eval_factor(name=amt_rev_v4, name_cn=额反转4, expr=CsNormRank(TsMeanRoll(bar.5m.amt_todz_5d, d)), note=…): 没做成 — 未落文件: 与已试候选 `amt_rev_v3` 同式
