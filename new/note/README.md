# note — 记录

提全局记录: 会话的产出之一是对问题的认识, 记录跨会话、跨作用域累积, 研究员据此加特征、加工具、改规则, 后续会话经 `find.notes` 查得到. 门槛低: 只能近似、要绕弯、天花板明显就提; 提完照常接着做. 组工具, 调用写 `{"tool": "note", "args": {"op": …}}`, 结果标题写 `note.op`. 记录类 op 一律 `title` + 几栏 + `ref` (附议 / 补充已有一条时写它的编号).

| op        | 记什么                                       | 栏                                   | 编号 |
| --------- | -------------------------------------------- | ------------------------------------ | ---- |
| `insight` | 证实 / 证伪了一条对后续有用的规律            | `evidence` · `reach` · `use`         | I    |
| `feature` | 想刻画的量现有叶没有或只能近似               | `define` · `mechanism` · `gap`       | F    |
| `issue`   | 结果不对 (bug), 或规则 / 工具可以更好 (idea) | `type` (bug / idea) · `detail`       | B    |
| `help`    | 本组各 op 的完整参数与返回 (本 README 原文)  | —                                    | —    |

版式同 view: `##` 调用 (标题只写 `title`, 栏的长文不进标题) + 一行结果. 记录本身不回显 (研究员在界面里看全文).

## 示例返回

| 文件             | op        | 情形                       |
| ---------------- | --------- | -------------------------- |
| `01_insight.md`  | `insight` | 新提                       |
| `02_feature.md`  | `feature` | 附议已有一条 (`ref`)       |
| `03_issue.md`    | `issue`   | idea                       |
| `04_fail.md`     | `feature` | `ref` 不存在, 没做成       |
| `05_folded.md`   | 各 op     | 折叠后留原文               |

调用:
- `01_insight.md`: `{"op": "insight", "title": "成交额 z 值的反转在 14:00 后失效", "evidence": "…", "reach": "…", "use": "…"}`
- `02_feature.md`: `{"op": "feature", "title": "大单挂单存续时长", "define": "…", "mechanism": "…", "gap": "…", "ref": "F5"}`
- `03_issue.md`: `{"op": "issue", "title": "想按行业看分层", "type": "idea", "detail": "…"}`
- `04_fail.md`: `{"op": "feature", "title": "大单挂单存续时长", "define": "…", "mechanism": "…", "gap": "…", "ref": "F9"}`
