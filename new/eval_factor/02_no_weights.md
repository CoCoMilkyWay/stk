## [#16] eval_factor(name=lim_up_v1, name_cn=涨停1, expr=CsRank(TsSumRoll(bar.15m.lim_up_hit, d)), note=…) — 无权重

Search 没有一个参数点算得出滚动窗 (几乎不触发 / 评估期太短); 先 `view {exprs: ["bar.15m.lim_up_hit"]}` 看它为什么没有有效行
