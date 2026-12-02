# Agent 工具

| 层   | 类别 | 工具                 | 模式                    | 异常 / 辅助 | 内容                                                           | 必填                                    | 可选                          |
| ---- | ---- | -------------------- | ----------------------- | ----------- | -------------------------------------------------------------- | --------------------------------------- | ----------------------------- |
| 研究 | 观察 | `view` 看表达式      | ├ `feature` 特征        |             | 表达式 · 分布 (叶 · 表达式) · 结构 (时间 · 资产 · 记忆 · 相关) | `exprs`                                 | `from` `to`                   |
|      |      |                      | ├ `factor` 因子         |             | 表达式 · 要点 · 分布 · 收益 · 对照 · 持仓                      | `factor`                                | `exprs` `from` `to`           |
|      |      |                      | ├ `fail` 没做成         | ✗           | 一行原因                                                       |                                         |                               |
|      |      |                      | └ `folded` 折叠         | ✗           | 各部分关键数各一行                                             |                                         |                               |
|      | 调参 | `eval_factor` 调参   | ├ `weights` 有权重      |             | 最佳式 · 最佳 vs 平均对照表 · 分年 · 累计分层 / 分年 rIC 柱图  | `name` `name_cn` `expr` `note`          |                               |
|      |      |                      | ├ `no_weights` 无权重   | ✗           | 一行原因 + 先看什么                                            |                                         |                               |
|      |      |                      | ├ `fail` 没做成         | ✗           | 一行原因                                                       |                                         |                               |
|      |      |                      | └ `folded` 折叠         | ✗           | 思路 + 判优的数                                                |                                         |                               |
| 辅助 | 个例 | `view_stock` 看个股  | ├ `day` 一天            |             | 当日 · 火花线 · 分段 · 逐行                                    | `code` `date`                           | `factor` `exprs` `rows`       |
|      |      |                      | ├ `days` 多日           |             | 火花线 · 逐日                                                  | `code` `from` `to`                      | `factor` `exprs`              |
|      |      |                      | ├ `fail` 没做成         | ✗           | 一行原因                                                       |                                         |                               |
|      |      |                      | └ `folded` 折叠         | ✗           | 当日 / 因子各一行                                              |                                         |                               |
|      |      | `view_book` 看盘口   | ├ `continuous` 连续竞价 |             | 当日 · 窗口 · 火花线 · 逐时表 · 大单 · 全簿剖面                | `code` `date` `time`                    |                               |
|      |      |                      | ├ `auction` 集合竞价    |             | 同上; 逐时表多参考价 / 匹配 / 未匹配                           | `code` `date` `time`                    |                               |
|      |      |                      | ├ `fail` 没做成         | ✗           | 一行原因                                                       |                                         |                               |
|      |      |                      | └ `folded` 折叠         | ✗           | 窗口 / 大单各一行                                              |                                         |                               |
|      | 查阅 | `find` 查系统        | ├ `leaves` 特征叶       |             | 叶表: 名 · TS / CS · Cat2 · 落盘值 · 公式 · 说明               | `op`                                    | `query` `n` `skip`            |
|      |      |                      | ├ `tried` 已试候选      |             | 候选表: 结局 · 最佳式 · mono · 门槛 · 模板 · 思路              | `op`                                    | `query` `n` `skip`            |
|      |      |                      | ├ `library` 正式库      |             | 因子表: 最佳式 · mono · rIC · 净多空 · 模板                    | `op`                                    | `query` `n` `skip`            |
|      |      |                      | ├ `notes_list` 记录概览 |             | 每类一张表: 编号 · 日期 · 作用域 · 标题 · 附议                 | `op`                                    | `query` `n` `skip`            |
|      |      |                      | ├ `notes_full` 记录全文 |             | 每条一节: 证据 · 范围 · 用法                                   | `op` `kind`                             | `query` `n` `skip`            |
|      |      |                      | ├ `help` 本组说明       | ✗           | 本组参数与返回                                                 | `op`                                    |                               |
|      |      |                      | ├ `none` 无命中         | ✗           | 各词单独命中数                                                 |                                         |                               |
|      |      |                      | └ `folded` 折叠         | ✗           | 调用一行 + 命中数                                              |                                         |                               |
|      |      | `doc` 查研报         | ├ `reports` 查研报      |             | 版图 (阶段 × 流派 · 机构 · 年份 · 价值) · 研报表               | `op`                                    | `query` `n` `skip`            |
|      |      |                      | ├ `factors` 查研报因子  |             | 版图 (类别 · 流派 · 周期 × 预测期) · 因子表                    | `op`                                    | `query` `n` `skip`            |
|      |      |                      | ├ `read_card` 标注卡    |             | 元信息 · 阶段 · 结论 · 引用 · 因子表                           | `op` `id`                               | `skip`                        |
|      |      |                      | ├ `read_outline` 目录   |             | 每节一行: 标题 · 字数                                          | `op` `id` `part: "outline"`             |                               |
|      |      |                      | ├ `read_text` 原文      |             | 某节原文 + 接着读                                              | `op` `id` `part: "text"` `sec`          | `skip`                        |
|      |      |                      | ├ `help` 本组说明       | ✗           | 本组参数与返回                                                 | `op`                                    |                               |
|      |      |                      | ├ `none` 无命中         | ✗           | 各条件单独命中数                                               |                                         |                               |
|      |      |                      | └ `folded` 折叠         | ✗           | 调用一行 + 命中数                                              |                                         |                               |
|      | 沟通 | `note` 提记录        | ├ `insight` 发现        |             | 记录编号一行                                                   | `op` `title` `evidence` `reach` `use`   | `ref`                         |
|      |      |                      | ├ `feature` 特征申请    |             | 记录编号一行 (附议)                                            | `op` `title` `define` `mechanism` `gap` | `ref`                         |
|      |      |                      | ├ `issue` 问题          |             | 记录编号一行                                                   | `op` `title` `type` `detail`            | `ref`                         |
|      |      |                      | ├ `help` 本组说明       | ✗           | 本组参数与返回                                                 | `op`                                    |                               |
|      |      |                      | ├ `fail` 没做成         | ✗           | 一行原因                                                       |                                         |                               |
|      |      |                      | └ `folded` 折叠         | ✗           | 调用一行 + 结果                                                |                                         |                               |
|      |      | `ask_human` 问研究员 | ├ `answered` 已答       |             | 每题一节: 选了 · 是否照推荐 · 附言                             | `questions` (每题 `prompt` `options`)   | 每题 `multiple` `recommended` |
|      |      |                      | └ `folded` 折叠         | ✗           | 原文照留                                                       |                                         |                               |
| 流程 | 收尾 | `finish` 收尾        | ├ `submit` 入库         |             | 入库一行, 会话结束                                             | `name`                                  |                               |
|      |      |                      | ├ `miss` 未入库         |             | 未达门槛的数, 会话结束                                         | `name`                                  |                               |
|      |      |                      | ├ `none` 不提交         |             | 会话结束                                                       | —                                       |                               |
|      |      |                      | └ `fail` 没收尾         | ✗           | 一行原因, 会话照常                                             |                                         |                               |
