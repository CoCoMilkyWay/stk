# lob/ts/order_flow/Flow 主动成交 / 新增委托 / 撤单
- `{amt,vol,n}_taker_{bid,ask}`: 主动买 / 主动卖的成交 额 / 量 / 笔. 侧 = **主动方** (吃单方) 的方向.
- `dlogp_taker_{bid,ask}`: 这些成交的 Σ 1e4·Δln(成交价) (基点, 相对上一笔任意成交; 原值): 主动买推高 / 主动卖压低了多少价.
- `{amt,vol,n}_maker_{bid,ask}`: **新增委托** 额 / 量 / 笔 = 所有新报进来的买 / 卖委托, 含到达即成交的进攻性委托, 也含挂在远档的; 不是 "被动成交".
- `{amt,vol,n}_cancel_{bid,ask}`: 撤单 额 / 量 / 笔 (侧 = 被撤委托的方向).
- `vol_maker_lim_{bid,ask}`: 以跌停价挂买 / 涨停价挂卖的委托量 (远离成交的 "彩票" 挂单; 封板时的排队也在这里).
- `vol_first30s`: 本分钟前 30 秒成交量. `vwap` / `twap`: 本分钟成交量加权 / 时间加权均价 (元, 不复权; 无成交沿用上一值).
- 机制: 主动成交是真实交易, 体现急迫 / 知情一方的方向; 委托与撤单可以是虚的 (挂了再撤), 体现的是挂单者的姿态.
- 坑: 额 / 量 / 笔是 `[对数]`: 买 − 卖 = ln((1+买)/(1+卖)) 可作失衡, 买 + 卖不是总量. vwap / twap 是原价, 要和本股别的价相比才截面可比.

# lob/ts/order_flow/TradeSize 大笔主动成交 (按单笔成交额)
- `{amt,vol,n}_taker_{bid,ask}_ge_<阈>`: 单笔成交额 ≥ 阈值的主动买 / 主动卖 成交 额 / 量 / 笔; `dlogp_taker_{bid,ask}_ge_<阈>`: 这些成交的 Σ 1e4·Δln(成交价) (基点, 原值) = 大笔推价.
- 阈值: 固定金额 `4w` / `20w` / `100w` 元; 或本股前 5 日单笔成交额分位 `p50` / `p80` / `p84` / `p93` / `p95` / `p98` (个股自适应, 首日为 0).
- "≥" 是嵌套集 (≥100w ⊂ ≥20w ⊂ ≥4w); 全体 = Flow 的 taker.
- 机制: 大笔主动成交 = 急迫的大资金; 推了多少价 / 成交了多少额 = 冲击弹性.
- 坑: 按**一笔成交记录**的大小, 不是按委托: 一张大主动单扫多档会拆成多笔, 每笔都可能不够大. 按委托大小看用 OrderQuad.

# lob/ts/order_flow/OrderQuad 委托维度大小单四象限
- 每笔成交的买方委托与卖方委托按**委托大小 (元)** 各分大 / 小, 落四象限 (首字母 = 买方委托, 次字母 = 卖方委托): `bb` 大买×大卖, `bs` 大买×小卖 (大买单吃散户卖盘), `sb` 小买×大卖 (散户接大单抛压), `ss` 小买×小卖; 再按主动方向分 `bid` (主动买) / `ask` (主动卖).
- 列: `{amt,vol,n}_od_{bid,ask}_{bb,bs,sb,ss}_<阈>` 额 / 量 / 笔. 阈值: `4w` / `20w` / `100w` 元; 或本股前 5 日委托申报额分位 `p50` … `p98` (首日为 0). 每个阈值各自一套完整分解, 不同阈值之间不是嵌套桶.
- 委托大小: 被动方 = 申报额; 主动方 = 截至本笔的累计成交额 (只用已发生的, 大单的前几笔会被记成小单).
- 机制 (边缘和): 大买单主动 = bid_bb + bid_bs; 大卖单主动 = ask_bb + ask_sb; 大买单被动接 = ask_bb + ask_bs; 大卖单被动挂出被吃 = bid_bb + bid_sb; 散户主动买 = bid_sb + bid_ss.
- 坑: 买卖任一侧不可信的成交被剔除, 四象限之和略小于 Flow 的 taker; 全部 `[对数]`, 边缘和不能直接相加.

# lob/ts/order_flow/OrderLife 委托生命周期 (快被吃 / 快撤 / 到达即成交)
- 按委托从挂出到事件的存续时长 age 计, 只算在簿的**被动挂单**:
  - `{amt,vol,n}_fill_{bid,ask}_lt_<τ>`: 挂出后 < τ 就被对手**主动单吃掉**的成交. 侧 = 挂单自身方向: `fill_bid` = 买挂单被主动卖吃掉 (属于主动卖成交), `fill_ask` = 卖挂单被主动买吃掉 (属于主动买成交).
  - `{amt,vol,n}_cancel_{bid,ask}_lt_<τ>`: 挂出后 < τ 就被自己撤掉 (闪撤).
- τ ∈ {1s, 10s, 60s, 300s}, 嵌套集 (lt_1s ⊂ lt_10s ⊂ …); 全体 = Flow 的 taker / cancel.
- `n_marketable_{bid,ask}`: 到达即成交 (首笔成交时是主动方) 的委托**张数**, 一张扫多档只计 1 = 广义市价单个数; 与 Flow `n_taker` (成交笔数) 对比 = 每张主动单扫了几笔.
- 机制: 新挂的买单很快被砸 (fill_bid 多) = 卖方急迫, 在消化刚出现的买盘; 快撤 = 试探 / 虚挂 / 算法刷新报价, 撤的一侧是挂单者的方向 (cancel_ask 多 = 卖方挂单不实).
- 坑: **fill 的侧与主动方向相反**, 别把 fill_bid 当买方力量.

# lob/ts/order_flow/Moment 单笔尺度的高阶矩
- `vol{2,3,4}_{taker,maker,cancel}_{bid,ask}`: 分钟内各笔 (主动成交 / 新增委托 / 撤单) 量的 Σ|O|², Σ|O|³, Σ|O|⁴ (股^k). 与 Flow 同侧的 vol / n 合出单笔量的分布: 例 Σ|O|² / Σ|O| = 量加权的平均单笔量 (越大 = 量集中在大单).
- `px{1,2}_maker_{bid,ask}`: 新增委托价的 ΣP, ΣP² (元; 市价单不入); 与 n_maker 合出平均委托价与委托价离散 (挂得远不远).
- `amt2_od_{bid,ask}`: 每张买 / 卖委托累计成交额平方的分钟增量 (不论主动被动); 日内累计 = Σ 各委托成交额² → 买 / 卖单集中度 (HHI ≈ amt2_od / 总成交额²; 高 = 成交集中在少数大委托).
- 坑: 幂和都是 `[对数]`: 对数相减 = 原量之比的对数 (ln(1+Σ|O|²) − ln(1+Σ|O|) ≈ ln 加权均笔量), 窗口内只能对数平均, 做不出原量的窗口和.

# lob/ts/order_flow/MakerSeq 委托方向序列
- d = +1 买委托 / −1 卖委托 (所有新增委托按到达顺序, 不论大小、价位、是否成交).
- `dir_acf_maker_{1,5,20}`: 分钟内各委托的 d_τ·d_{τ−k} 的均值 (滞后项可跨分钟); 高 = 同向委托扎堆 (拆单、跟风、算法连续下单), 低 / 负 = 买卖交替 (做市式).
- `runlen_maker_{bid,ask}`: 分钟内连续同向委托段的平均段长; 买段长 > 卖段长 = 买方在连续拆单.
- 坑: 不分大小与激进度 (挂远档的小单也算); 无已结束段时 runlen 沿用上一值.

# lob/ts/book/Book 盘口状态 (分钟内时间加权)
- 每列 = 分钟内时间加权均值 (状态在两次盘口更新之间持有):
  - `spread_l{1,5,10}`: 第 N 个价位 (a_N − b_N) / mid (基点; 单个价位, 非前 N 档累计); `spread_w_{5,10}`: 前 N 档量加权价差.
  - `qty_{bid,ask}_{1,5,10,all}` / `amt_…`: 前 N 档量 / 金额深度 (all = 全簿单侧); `tlr_{bid,ask}_{1,5,10}`: 前 N 档占全簿比 (越大越易被击穿); `qty_eff_1`: min(一档买量, 一档卖量).
  - `obi_{1,5,10,all}`: (买量 − 卖量) / (买量 + 卖量) ∈ [−1, 1], 正 = 买方挂单厚.
  - `cost_{buy,sell}_{10w,100w,300w}`: 立刻吃掉 A 元的成交均价相对 mid 的偏离 (基点) = 冲击成本.
  - `micro` / `mid`: 量加权中间价 / 中间价 (元, 原价).
- 机制: 盘口是**被动方**的静态姿态 (挂单意愿与流动性). 厚的一侧常是阻力 (挂单墙) 而非推力; 价差宽 / 深度薄 = 流动性差、信息不对称大、冲击强.
- 坑: 挂单可撤可虚挂, 不等于成交; 分钟内全程无定义 → 沿用上一分钟值 (含跨日); 深度是 `[对数]`, 价差 / 失衡 / 成本是原值.

# lob/ts/volatility/Realized 已实现波动 (成交价网格)
- 在 3s / 15s 等距格上取成交价 (前一笔价) 得格收益 r (基点), 每分钟 (下列各列带格长后缀 `_3s` / `_15s`, 如 `rv_15s`): `rv` = Σr², `rv_up` / `rv_dn` = 上行 / 下行半方差, `rm3` = Σr³, `rm4` = Σr⁴, `r_max` / `r_min` = 格收益极值, `bpv` / `tpv` = 双幂次 / 三幂次变差 (对跳跃稳健的连续部分), `rv_bigup` / `rv_bigdn` = |r| > 4σ (σ 由前一日估) 的大跳跃方差.
- `path_len` = Σ|1e4·Δln 成交价| 逐笔路径长 (基点).
- 机制: rv − bpv ≈ 跳跃; rv_up 对 rv_dn = 波动的方向不对称; path_len 对比该段收益的绝对值 = 来回震荡 (噪声交易) 程度.
- 坑: 无成交的格收益 = 0 (不活跃的票 rv 偏小); 幂和是 `[对数]`, 极值与 path_len 是原值.

# lob/ts/volatility/RealizedMid 中间价变化 (逐次盘口更新)
- 每次盘口更新 r = 1e4·Δln(mid) (基点), 每分钟: `rv_mid` / `rv_up_mid` / `rv_dn_mid` / `rm3_mid` / `rm4_mid` / `r_max_mid` / `r_min_mid`.
- 机制: 报价层面的波动 (不需成交); 与 Realized (成交价) 对比 = 成交价的买卖反弹噪声 vs 报价的真实移动.
- 坑: 事件型, 盘口更新越频繁和越大 (与活跃度混在一起); 无更新的分钟全 0.

# lob/ts/auction/Auction 开盘集合竞价
- 两阶段: `auc1` = 09:15–09:20 (可撤单), `auc2` = 09:20–09:25 (不可撤). 09:25 冻结, **当日之后每一行读到同一个值** (09:15–09:24 的行读到运行中的值).
- 委托 / 撤单: `{vol,n}_maker_{bid,ask}_auc{1,2}`, `{vol,n}_cancel_{bid,ask}_auc1`.
- 盘口 (同样带 `_auc{1,2}`): `n_snap` 更新次数, `n_snap_{up,dn}` 参考价上行 / 下行次数, `px` 阶段末簿价 (元), `px_{max,min}` 阶段内簿价极值, `qty_match` 阶段末虚拟匹配量, `qty_imb` 阶段末未匹配量 (正 = 买剩, 负 = 卖剩; `[对数]` 保号).
- 机制: 隔夜信息与开盘意愿; auc1 可撤 → 虚挂与诱导多 (撤单多 = 试探), auc2 不可撤 → 真实意愿; px_auc2 相对前收 = 开盘跳空.
- 坑: 全日同值, 截面根下全天同一排序; 价是原价, 要与 `bar.1d.pre_close` 等相比.

# lob/ts/basic/Kline 逐笔还原分钟 K
- `lob_open` / `lob_high` / `lob_low` / `lob_close`: 逐笔成交还原的分钟 OHLC (元, 不复权); 与 bar.1m 的 K 线同义, 数据源不同.
- 坑: 原价, 跨股不可比; 跨日 (除权) 要乘复权因子.

# lob/ts/basic/Tod 成交活跃度 · 同分钟 z 值
- x = 本分钟成交额 / 量 (主动买 + 主动卖); `lob_{amt,vol}_todz_{5,10}d` = (x − μ) / σ, μ / σ = 前 5 / 10 个交易日**同一分钟**的均值 / 标准差 (不含今天).
- 机制: 去掉日内 U 形与个股量级后的放量程度, 截面可比.
- 坑: 样本 < 3 或 σ = 0 → 0 (竞价空窗分钟恒 0); 单分钟噪声大.

# lob/ts/basic/Noise 白噪声对照
- `lob_noise`: 每行独立的噪声, 不含信息. 只作对照: 把式子的某一部分换成它成绩不变 = 那部分没起作用.

# bar/ts/basic/Kline K 线 (不复权)
- bar.1m `open` / `high` / `low` / `close`; 分钟箱 `<价>_<n>min` (首箱 = 09:15–09:30 竞价段; 另有 `vwap_<n>min`); 日 `<价>_day` / `vwap_day`. 元, 不复权.
- 日层另有后复权 `{open,high,low,close,vwap}_adj_day` (× 复权比, 首日归一), 跨日价格运算直接用.
- 坑: 不复权的价跨日 (除权日) 比较价格水平要乘 `bar.1d.adj_factor`.

# bar/ts/basic/Trade 成交量 / 额 (不分方向)
- bar.1m `volume` / `amount`; 分钟箱 `volume_<n>min` / `amount_<n>min`; 日 `volume_day` / `amount_day`. `[对数]`.
- 坑: 不分主动买卖; 分方向的在 Lob 档 Flow.

# bar/ts/basic/Tradable 可成交标记
- `can_buy_<层>` / `can_sell_<层>`: 行末能否买入 (未封涨停) / 卖出 (未封跌停), 0/1.
- 坑: 离散值, 不能直接作根输入; 只作条件或窗口频率 (封板频率).

# bar/ts/basic/Tod 成交活跃度 · 同 5 分钟箱 z 值
- `{amt,vol}_todz_{5,10}d`: 本 5 分钟箱成交额 / 量相对前 5 / 10 个交易日同一箱的 z 值 (不分方向; 样本 < 3 或 σ = 0 → 0).

# bar/ts/basic/Noise 白噪声对照
- `noise_gauss`: 每行独立的噪声, 不含信息, 只作对照.

# bar/ts/basic/Intraday 日内位置与短窗收益
- bar.1m `ret_lag{5,15,30}`: 现价相对 5 / 15 / 30 分钟前 (早于当日首行的基准 = 前收); `ret_open` 开盘至今; `gap_open` 隔夜缺口 (开盘后日内恒定).
- `pos_intra` 现价在当日至今高低区间的位置 (0 = 低点, 1 = 高点); `rebound_intra` 离日内低点涨幅 (≥ 0); `pullback_intra` 离日内高点跌幅 (≤ 0).
- 坑: 三个位置量任两个定出第三个, 不必同入一式; 首笔成交前 NaN; 一字板 `pos_intra` NaN.

# bar/ts/basic/DayShape 日内形态 + 分钟涨跌法净流入
- bar.1m `flow_net`: 当日至今分钟涨跌法净流入额 / 成交额 (分钟收 > 上一价记 +, < 记 −, 平随上一方向; 首分钟对前收; 同 Market FLOW 页口径), 无方向信息的 Bar 档资金流代理.
- 日 `flow_net_day` = 全日同量; 首 / 尾半小时 `ret_head_day` (开盘至 10:00) / `ret_tail_day` (14:30 至收盘) 的收益与 `amt_head_day` / `amt_tail_day` 成交额占全日 (含开 / 收盘集合竞价); 上 / 下午 `ret_am_day` (开盘至 11:30) / `ret_pm_day` (11:30 至收盘) 的收益.
- 坑: 隔夜缺口 `gap_open` × 上午 × 下午 = 全日收益, 三段任两段定出第三段; 上午无成交 → 上午 / 下午收益 NaN; 盘中各行读到前一交易日的值.

# bar/ts/basic/MovingAverage 均线偏离 / 高低分位 (5 分钟箱)
- `ma_dev_{5,25,100}d`: 后复权现价相对 5 / 25 / 100 日均线 (5 分钟箱滚 N×49 箱) 的偏离.
- `hl_pos_{5,25,100}d`: 现价在近 N 日 5 日均线最高 / 最低之间的位置 (0 = 低点, 1 = 高点, 可越出 [0, 1]); 高低取在均线上, 不受插针影响.
- 层: bar.5m 原生; bar.30m `*_30min` / bar.1d `*_day` 是同一量在 30 分钟箱末 / 收盘的值 (30 分钟层 / 日层因子直接用).
- 坑: 窗未满 (上市 / 库首日后 N 日内) NaN; 停牌日按携带价照常占格.

# bar/ts/basic/Liquidity 流动性窗口量
- bar.1m `hl_30m`: 近 30 个连续竞价分钟 (当日内, 竞价段不进窗) 有成交分钟的 ln(高 / 低) 均值; 跨日清零.
- 日 `amt_{N}d` (`[对数]`) / `hl_{N}d` / `illiq_{N}d`, N ∈ {5, 20, 60, 120, 250}: 近 N 个交易日 (含当日) 有成交日的日成交额 / ln(日高 / 日低) / Amihud 非流动性 (|后复权日收益| ÷ 日成交额 [亿元]) 均值.
- 坑: `hl_30m` 开盘后前若干分钟窗短、噪声大, 窗内无成交 NaN; 日窗有成交日 < N / 2 NaN, 停牌日不计.

# bar/ts/basic/LongWin 长窗位置 / 回撤 / 乖离 (日)
- 窗 N ∈ {5, 20, 60, 120, 250} (日频长窗族 LongWin / Liquidity / Turnover / DayRet 同一套).
- `pos_{N}d`: 后复权收盘在近 N 个交易日后复权高低区间的位置 (0 = 低点, 1 = 高点).
- `rebound_{N}d` 离 N 日低点涨幅 (≥ 0); `pullback_{N}d` 离 N 日高点跌幅 (≤ 0, 即回撤); 与 Intraday 的 `pos_intra` / `rebound_intra` / `pullback_intra` 同式, 区间换成近 N 日.
- `hi_age_{N}d` / `lo_age_{N}d`: 距 N 日最高 / 最低点所在日的交易日数 (0 = 当日): 跌了多久 / 涨了多久, 配回撤看跌速.
- `bias_{N}d`: 乖离率 = 后复权收盘 / 近 N 日有成交日收盘均值 − 1.
- 机制: 长窗的位置决定短期反转能否兑现: 趋势中的回调与下降中继、超跌与高位, 在近一月的窗口里分不开.
- 坑: 三个位置量任两个定出第三个, 不必同入一式; 停牌日不计, 窗内有成交日 < N / 2 NaN; 盘中各行读到前一交易日的值.

# bar/ts/basic/DayRet 日收益矩 (日)
- `ret_sd_{N}d` / `ret_skew_{N}d` / `ret_kurt_{N}d`, N 同 LongWin: 近 N 个交易日有成交日后复权对数收益的样本标准差 (不年化) / 偏度 / 超额峰度.
- 坑: 有效日 < N / 2 NaN; 窗内收益近乎全同 (连板) 偏度 / 峰度 NaN; 5 日窗的偏度 / 峰度样本极少, 噪声大; 盘中各行读到前一交易日的值.

# bar/ts/basic/LimitDay 日涨跌停标记 + 连板 (日)
- `lmt_{open,close,touch,flat}_{up,dn}`: 开盘在板 / 收盘封板 / 盘中触及 / 一字 (全日在板), 0/1; `lmt_streak_{up,dn}`: 连续收盘封板的交易日数 (含当日; 停牌日不计不断).
- 坑: 离散值, 只作条件或窗口频率; 无涨跌幅限制 → 0; 停牌 / 无成交日 NaN; 盘中各行读到前一交易日的值.

# bar/ts/basic/Oscillator 经典技术指标 (日)
- 后复权日 K + 日成交额, 只在有成交日推进, 递推口径同通达信: `macd_{dif,dea,hist}` (÷ 收盘), `kdj_{k,d,j}`, `rsi_14d`, `cci_14d`, `atr_14d` (÷ 收盘), `boll_pos` (%b) / `boll_width`, `trix_12d`, `bbic`, `psy_12d`, `ar_26d` / `br_26d`, `cr_20d`, `vr_26d` (额代量), `mfi_14d` (额 = 资金流), `bull_power` / `bear_power` (÷ 收盘).
- 坑: 摆动类保留 0~100 刻度; 序列不足 (新股 / 复牌初期) NaN; 金叉死叉 / 背离 = 相邻行纯函数, 用算子写; 盘中各行读到前一交易日的值.

# bar/ts/basic/Turnover 换手率 (日)
- `turn_day` / `turn_free_day`: 日成交量 / A 股流通股本 · 自由流通股本; `turn_{N}d` / `turn_free_{N}d`, N 同 LongWin: 近 N 个交易日有成交日的均值 (基本面族的 `turn_20_250` = 20 日 / 250 日换手比).
- 自由流通 = A 股流通扣大股东 / 战略等锁定持股; 小盘控股集中的票两口径差得多, 自由口径更贴可交易筹码 (自由流通股本叶 `free_shares` 在基本面族).
- 坑: 无成交日日值为 0, 均值窗不计; 换手已除股本, 截面可比 (成交额是规模的影子, 换手不是); 盘中各行读到前一交易日的值.

# bar/ts/fund/Fund 日频基本面与风格
- 盘中各行读到的是前一交易日收盘后的值 (日内不变). 价格限制 `lim_up` / `lim_dn` / `pre_close` / `adj_factor` 读到的就是当日适用值. find.leaves 说明里的 "次日" 是落盘口径 (D 日那行存 D + 1 日适用的值), 按可见时点读到的正是当日的.
- 品类: 状态 (`ind_l1` 一级行业 id、`board` 板块 id、`list_age`、`is_margin`、`st_*`, 过滤表 `flt_*` (1 = 滤掉)), 股本 (总 / A 股流通 / 自由流通 `free_shares`), 两融 (`rz_*` / `rq_*`), 日成交笔数 `deal_n` (万笔), 财务三表 (`bs_*` MRQ: 总量 / 流动 / 有息负债及其分项 `bs_{stb,ncl1y,ltb,bond}` / 营运项 `bs_{ar,nr,prepay,oar,ctr_a,inv,ap,np,adv,emp,tax,oap}` / 长期资产 `bs_{fa_cip,intang,gw,dev,rou,lt_eqi,inv_re,fin_a}` / 权益 `bs_{eq,minority,share,capr,re,treas}` / `bs_lease`; `pl_*` / `cf_*` 分单季 `_q` / 滚动 `_ttm` / 上年 `_lyr`: 利润表含营收成本、四费 `pl_{sell,admin,rd,finexp}`、`pl_levy` / `pl_impair` / `pl_invest` / `pl_fv` / `pl_oinc` / `pl_nonop`、扣非归母 `pl_npd`, 现金流含三大净额、`cf_capex` / `cf_div` / `cf_da` 与收付明细 `cf_{sales,goods,emp,inv_paid,acq,disp,equity,borrow,repay}`; 营收 / 营业利润 / 归母净利 / 经营现金流另有单季同比 `_q_yoy` 与标准化超预期 `_q_sue`; 营收 / EPS 的 5 年增长 `pl_{rev,eps}_g5y`; `roe_ttm` / `roa_ttm` / `dy_ttm` / `cf_ocf_ttm_chg` / `cf_ocf_ttm_yoy` / `bs_ta_yoy`; 财报距今 `days_since_report` / 距下一份预约披露 `days_to_report`), 行情风格 (`ret_12_1`, N 日收益 `ret_{1,5,20,60,120,250}d` 与所属一级行业等权指数同窗收益 `ind_ret_{N}d` (相对行业 = 两者之差), `turn_20_250` = 20 日均换手 / 250 日均换手 (与 `ret_12_1` 同写法), `ivol`, `resvol`, `beta`, `trend`), 估值史 (`{pe,pb,ps,pcf,dy,roe,roa}_pct5y` = 自身近 5 年加权分位 0~100, 估值类高 = 贵, roe / roa 高 = 高; `*_lo_curv` = 5 年最低档 band 近 3 年的曲度, < 0 = 拐头向下).
- 事件 (最近一次事件的值 + 距今 `days_since_*` 日历日, 无事件 NaN): 股本变更 (`rest_ratio` 限售 / 总股本, `unlock_ratio` 最近一次解禁 / 总股本), 业绩预告 (`forecast_dir` ±1 / 0, 归母净利同比中值 `forecast_yoy`, 归母净利中值 `forecast_np` 亿元), 业绩快报 (归母净利同比 `express_yoy`, 归母净利 `express_np` 亿元, 摊薄 ROE `express_roe`), 股东户数 (`holder_n` 万户, 环比 `holder_chg`, 同比 `holder_yoy`; 降 = 筹码集中), 龙虎榜 (`lhb_n_20d` 近 20 日上榜日数, 最近一次榜单席位净买 / 成交占个股成交额 `lhb_net_ratio` / `lhb_deal_ratio`), 分红送转 (`days_to_exdiv` / `days_since_exdiv` 距下一个已公告 / 最近一次已过的除权除息日, 最近一次送转每股 `bonus_ratio`), 配股 (`allot_ratio`).
- 用途: 微观结构信号的条件 (在哪类票上强) 或风格对照; 事件类配 `days_since_*` 截出事件窗.
- 坑: 日内不变, 单独作根输入只给日间排序; 规模类量 (总资产、净利润) 与市值强相关; 事件值在下次事件前一直沿用, 不配距今就混进了陈旧事件.

# bar/ts/fund/Valuation 实时估值 (5 分钟箱末)
- `mcap` / `fmcap` (亿元), `pe_ttm` / `pb_mrq` / `ps_ttm` / `pcf_ttm` / `pe_lyr` (静态) / `pe_ded_ttm` (扣非) / `ev_ebit_ttm` (EV = 市值 + 有息负债 + 少数股东权益 − 货币资金) (市值 / 财务量, 亏损为负), `lmt_up` / `lmt_dn` (箱末价在涨 / 跌停, 日层对应 `lmt_close_{up,dn}`), `low_px` (< 1 元).
- 层: bar.5m 原生; 市值与七估值另有 bar.30m `*_30min` / bar.1d `*_day` (30 分钟箱末 / 收盘的值).
- 坑: 比率在分母近 0 时极端 (用倒数口径的 `*_cs` 更稳); 标记列是 0/1.

# bar/cs/basic/Kline 股价截面分位
- `close_cs`: 分钟收盘价去极值后的截面分位.

# bar/cs/fund/Fund 基本面截面分位 (日频)
- `dy_ttm_cs` / `roe_ttm_cs` / `roa_ttm_cs`: 行业 / 市值中性化后的截面分位; `cf_ocf_ttm_chg_cs` / `rz_bal_cs` / `rq_bal_cs`: 去极值后的截面分位.

# bar/cs/fund/Valuation 估值截面分位 (5 分钟)
- `ep_ttm_cs` / `bp_mrq_cs` / `sp_ttm_cs` / `cp_ttm_cs` / `ep_lyr_cs` / `ep_ded_ttm_cs` / `ebit_ev_ttm_cs`: 估值倒数经行业 / 市值中性化后的截面分位; `mcap_cs` / `fmcap_cs`: 市值截面分位.
- 层: bar.5m 原生; bar.30m `*_cs_30min` / bar.1d `*_cs_day` 在 30 分钟箱末 / 收盘的截面上算.
