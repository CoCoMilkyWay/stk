[已折叠] [#14] eval_factor(name=amt_rev_v3, name_cn=额反转3, expr=CsRank(TsMeanRoll(bar.15m.amt_todz_5d, d)), note=相对 amt_rev_v2 把 5 行均值换成搜窗长…) — 有权重, 未达门槛
- 最佳 `-CsRank(TsMeanRoll(bar.15m.amt_todz_5d, d=12))` · 中位 mono 0.612 (24 点平均 0.508) · 全期 mono 0.874 < 门槛 0.9 · 每期净多空 +2.09bp · 年换手 42 倍

[已折叠] [#16] eval_factor(name=lim_up_v1, name_cn=涨停1, expr=CsRank(TsSumRoll(bar.15m.lim_up_hit, d)), note=…) — 无权重: 没有一个参数点算得出滚动窗

[已折叠] [#17] eval_factor(name=amt_rev_v4, name_cn=额反转4, expr=CsNormRank(TsMeanRoll(bar.15m.amt_todz_5d, d)), note=…) — 没做成: 与 amt_rev_v3 同式 (只换了截面根)
