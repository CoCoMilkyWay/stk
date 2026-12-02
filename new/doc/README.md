# doc — 研报

研报库: 定方向、造新特征、或卡住找不到可研究的现象时查. 借机制不借数字: 研报的统计是其自己股票池与预测期上的数, 不可比. 组工具, 调用写 `{"tool": "doc", "args": {"op": …}}`, 结果标题写 `doc.op`. 列表类 op 一律 `query` / `n` / `skip`; 没列完 / 没读完时结果末尾给接着看的参数.

| op        | 干嘛                                        | 结果                                                              |
| --------- | ------------------------------------------- | ----------------------------------------------------------------- |
| `reports` | 按 阶段 → 流派 → 关键词 逐层收窄研报        | 版图 (阶段 × 流派 · 机构 · 年份 · 价值) + 研报每篇一行            |
| `factors` | 查研报里同类因子的定义与机制                | 版图 (类别 · 出处流派 · 数据周期 × 预测期) + 因子每个一行         |
| `read`    | 读一篇: 标注卡 → 目录 → 原文                | `part` 缺省 = 标注卡; `outline` = 目录每节一行; `text` = 某节原文 |
| `help`    | 本组各 op 的完整参数与返回 (本 README 原文) | —                                                                 |

版式同 view, 三级标题:
- `##` 调用
- `###` 部分: 命中 → 版图 → 列表 (`read`: 卡片 / 目录 / 原文)
- `####` 节: 只写名词; 口径写在节下第一行 `- 口径: …`

长字段 (结论 / 公式 / 摘录) 放末列. 放宽与无命中的写法同 find.

## 示例返回

| 文件                 | op        | 情形               |
| -------------------- | --------- | ------------------ |
| `01_reports.md`      | `reports` | 阶段 + 关键词收窄  |
| `02_factors.md`      | `factors` | 类别 + 关键词      |
| `03_read_card.md`    | `read`    | 标注卡             |
| `04_read_outline.md` | `read`    | 目录               |
| `05_read_text.md`    | `read`    | 某节原文, 没读完   |
| `06_none.md`         | `reports` | 无命中             |
| `07_folded.md`       | 各 op     | 折叠后只留调用一行 |

调用:
- `01_reports.md`: `{"op": "reports", "stage": "L1_factor", "query": "撤单", "n": 3}`
- `02_factors.md`: `{"op": "factors", "family": "microstructure", "query": "主动买", "n": 3}`
- `03_read_card.md`: `{"op": "read", "id": "htsc_2024_l2_cancel"}`
- `04_read_outline.md`: `{"op": "read", "id": "htsc_2024_l2_cancel", "part": "outline"}`
- `05_read_text.md`: `{"op": "read", "id": "htsc_2024_l2_cancel", "part": "text", "sec": 3}`
- `06_none.md`: `{"op": "reports", "query": "撤单 寿命 生存分析"}`
