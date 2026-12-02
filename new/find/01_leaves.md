## [#4] find.leaves(query=撤单 大单, n=3)

### 命中
- 命中 9 个叶, 在 3 组里; 列前 3 组

### 列表

#### 叶
- 口径: 同族只差计量 / 侧的叶合成一行, 列写花括号式; 落盘值 x = 原量, 否则写落盘变换; 公式是原量的

| 叶                                           | 中文名           | 英文名                 | TS / CS | Cat2      | 落盘值 | 公式                                                                     | 说明                                         |
| -------------------------------------------- | ---------------- | ---------------------- | ------- | --------- | ------ | ------------------------------------------------------------------------ | -------------------------------------------- |
| `lob.1m.{amt,n}_cancel_{bid,ask}_big` (4 个) | 大单撤买额       | Big Cancel Bid Amount  | TS      | raw       | [对数] | $\sum_{\tau \in \Delta t} \mathbb{1}[A_\tau \ge A^{big}] A^{cancel}_\tau$ | 分钟内撤掉的 ≥ 大单门槛的买单额 (元)         |
| `lob.1m.{amt,n}_place_{bid,ask}_big` (4 个)  | 大单新挂买额     | Big Place Bid Amount   | TS      | raw       | [对数] | $\sum_{\tau \in \Delta t} \mathbb{1}[A_\tau \ge A^{big}] A^{place}_\tau$  | 分钟内新挂的 ≥ 大单门槛的买单额 (元)         |
| `lob.1m.cancel_ratio_big`                    | 大单撤挂比       | Big Cancel / Place     | TS      | ratio_pos | x      | $\frac{A^{cancel,big}}{A^{place,big}}$                                    | 大单撤单额 / 大单新挂额; 无新挂 → NaN        |

- 没列完: 共 3 组, 已列 3 组
