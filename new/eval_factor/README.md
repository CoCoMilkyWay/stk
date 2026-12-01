# eval_factor — 回测

把一个模板 (自由参数写裸键 `d` / `k` / `k2` / `w`) 落成候选并回测: Search 采样自由参数, 每点按中位 mono 打分定方向, 最高的一点成最佳权重, 全量回测后交回最佳表达式与判优要用的数. 为什么好 / 差, 拿候选名去 `view {x, ret: true}` 看.

三种结局:

1. **有权重** — 最佳表达式 + 思路 + 频率 · 预测周期 + 最佳权重统计 (rIC / mono / 中位 mono / 毛多 / 毛空 / 毛多空 / 净多空 / 成本拆分) + 是否达入库门槛 + 其余权重各一行 + 分年 (看是不是集中在少数年份) + Search 概况 (看是不是孤峰挑出来的) + 累计分层与分年 rIC 两张正负柱图.
2. **没做成** — 没落文件 (同式 / 算子超上限 / 名字不合) 或 BROKEN, 一行原因, 改了重交.
3. **无权重** — 落了文件但 Search 没有一个参数点算得出滚动窗, 提示先用 `view` 看原料.

## 示例返回

- `01_weights.md` — 有权重: `{"name": "amt_rev_v3", "name_cn": "额反转3", "expr": "CsRank(TsMeanRoll(bar.5m.amt_todz_5d, d))", "note": "…"}`
- `02_unstaged.md` — 没做成: `{"name": "amt_rev_v4", "name_cn": "额反转4", "expr": "CsNormRank(TsMeanRoll(bar.5m.amt_todz_5d, d))", "note": "…"}`
- `03_null.md` — 无权重: `{"name": "lim_up_v1", "name_cn": "涨停1", "expr": "CsRank(TsSumRoll(bar.1m.lim_up_hit, d))", "note": "…"}`
- `04_folded.md` — 上下文折叠后留的一行 (有权重 / 没做成)
