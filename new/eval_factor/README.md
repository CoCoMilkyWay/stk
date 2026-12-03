# eval_factor — 调参

把一个模板 (自由参数写裸键 `d` / `k` / `k2` / `w`) 落成候选并回测: Search 采样自由参数, 每点按中位 mono 打分定方向, 最高的一点成最佳权重, 全量回测后交回最佳表达式与判优要用的数. 为什么好 / 差, 拿候选名去 `view {factor}` 看.

三种结局 (标题末尾写 `— 结局`):

1. **有权重** — 最佳表达式 + 思路 + 频率 · 预测周期 + Search 概况 + 是否达入库门槛 + 一张 "最佳 vs 全部参数点平均" 对照表 (rIC / mono / 中位 mono / 毛多 / 毛空 / 毛多空 / 净多空 / 成本 / 换手; 两列差得远说明最佳是孤峰挑出来的) + 成本拆分 + 分年 (看是不是集中在少数年份) + 累计分层与分年 rIC 两张正负柱图.
2. **无权重** — 落了文件但 Search 没有一个参数点算得出滚动窗, 一行原因, 提示先用 `view` 看原料.
3. **没做成** — 没落文件 (同式 / 算子超上限 / 名字不合) 或 BROKEN, 一行原因, 改了重交.

调用 `{name, name_cn, expr, note}`: name 仅 [A-Za-z0-9_], ≤ 64, 不与已有的重复; name_cn 1..10 字 (汉字或 ASCII 字母数字 / #); expr 是模板 (自由参数写裸键); note 写相对哪个基准改了哪一处、预期看到什么.

## 示例返回

| 文件               | 模式   | 内容                                                          |
| ------------------ | ------ | ------------------------------------------------------------- |
| `01_weights.md`    | 有权重 | 最佳式 · 最佳 vs 平均对照表 · 分年 · 累计分层 / 分年 rIC 柱图 |
| `02_no_weights.md` | 无权重 | 一行原因 + 先看什么                                           |
| `03_fail.md`       | 没做成 | 一行原因                                                      |
| `04_folded.md`     | 折叠   | 结局 + 判优的数                                               |

调用:
- `01_weights.md`: `{"name": "amt_rev_v3", "name_cn": "额反转3", "expr": "CsRank(TsMeanRoll(bar.15m.amt_todz_5d, d))", "note": "…"}`
- `02_no_weights.md`: `{"name": "lim_up_v1", "name_cn": "涨停1", "expr": "CsRank(TsSumRoll(bar.15m.lim_up_hit, d))", "note": "…"}`
- `03_fail.md`: `{"name": "amt_rev_v4", "name_cn": "额反转4", "expr": "CsNormRank(TsMeanRoll(bar.15m.amt_todz_5d, d))", "note": "…"}`
