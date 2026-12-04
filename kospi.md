# 韩指期货主连: 数据源调研

目标: 外盘里的韩指用 KOSPI 200 期货主连 (近 24h: 日盘 + 夜盘), 实时 (不延时), 有实时分钟; 沿用外盘这套基建 (快照 + 各级 K 轮询, 盘上只并不删, foreign_compose 合成).

实测于 2026-12-04 (KST 21:xx, 夜盘交易中).

## 合约

- KRX KOSPI 200 期货 (코스피200 선물), 季月 (3 / 6 / 9 / 12 月第二个周四交割); 另有 Mini KOSPI 200 (月度). 标的是 KOSPI 200, 不是综指.
- 日盘 08:45–15:45 KST (北京 07:45–14:45); 夜盘 18:00–次日 06:00 KST (北京 17:00–05:00), KRX 自营夜盘 (2025-06 起, 取代 Eurex 联动), 夜盘成交归下一交易日.
- "主连" 是行情商按近月拼的连续线, 交易所不给.

## 各源结论

| 源                        | 实时                                  | 日盘          | 夜盘        | 分钟                                      | 结论                                                                                                                                |
| ------------------------- | ------------------------------------- | ------------- | ----------- | ----------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| 新浪                      | -                                     | 无            | 无          | -                                         | 外盘期货 (hf_, 搜索类型 86) 股指只有 nq / ym / nk / es / vx / hsi (+ CHA50CFD); 韩国只有 znb_KOSPI (综指现货), 连 KOSPI200 现货都无 |
| 东方财富                  | -                                     | 无            | 无          | -                                         | 搜索只有 100.KS11 / 100.KOSPI200 (现货); push2 行情接口本机 502                                                                     |
| 腾讯                      | -                                     | 无            | 无          | -                                         | smartbox 搜不到                                                                                                                     |
| 华尔街见闻                | -                                     | 无            | 无          | -                                         | 搜索接口无                                                                                                                          |
| Naver                     | 是 (delayTime 0)                      | 有            | **无**      | 1m / 5m / 10m / 30m / 60m 各约 7 个交易日 | 日盘可用; 夜盘交易中快照仍 CLOSE @ 15:34:59, 分钟止于 15:34; 外盘期货 (路透 RIC, 如 NQcv1) 里也没有韩指                             |
| TradingView (KRX:K2I1!)   | 否 (delayed_streaming_1200 = 20 分钟) | 有            | 有          | 有                                        | 延时, 不合要求                                                                                                                      |
| Investing                 | ?                                     | 有            | 有          | 有                                        | Cloudflare 403 (网页 / tvc / api 全拦)                                                                                              |
| KIS 한국투자증권 Open API | 是                                    | 有            | 有          | 有 (REST 分钟查询 + WebSocket)            | 正源; 要 KIS 账户 + appkey, 韩国实名开户, 非居民基本开不了                                                                          |
| 盈透 IB (TWS API)         | 是 (需订 KSE 行情)                    | 有            | 未核实      | 有                                        | 要 IB 账户 + 常驻 TWS / Gateway, 形与新浪轮询差得最远                                                                               |
| krxviz.com (个人站)       | 约 10 秒一更                          | 有 (转 Naver) | 有 (转 KIS) | 当前一场 1m (只有收 + 量)                 | 免费可用; 个人站带广告, 无保障                                                                                                      |

韩国其他夜盘站 (sonmul.co.kr / nfutures.tradingforaliving.co.kr / finji.ai / tool.hikun.me) 同样转自券商 API (多为 KIS), 不比 krxviz 更稳.

## 可用接口

### Naver (日盘; 明文 HTTP 可, 无需 Referer)

- 快照: `http://polling.finance.naver.com/api/realtime/domestic/index/FUT`
  - `datas[0]`: `closePriceRaw` (现价) / `openPriceRaw` / `highPriceRaw` / `lowPriceRaw` / `compareToPreviousClosePriceRaw` / `accumulatedTradingVolumeRaw` / `marketStatus` / `localTradedAt` (KST ISO)
  - `stockExchangeType.delayTime = 0`
- 分钟 K: `http://api.stock.naver.com/chart/domestic/index/FUT/{minute,minute5,minute10,minute30,minute60}?startDateTime=YYYYMMDDHHMM&endDateTime=YYYYMMDDHHMM`
  - `[{localDateTime: "YYYYMMDDHHMMSS", openPrice, highPrice, lowPrice, currentPrice, accumulatedTradingVolume}]`
  - 时戳 = 根的起始时刻, KST; 各级都只留约 7 个交易日 (问更早也只回这些)
- 日 K: `http://api.stock.naver.com/chart/domestic/index/FUT/day?startDateTime=YYYYMMDD&endDateTime=YYYYMMDD`
  - `[{localDate, openPrice, highPrice, lowPrice, closePrice, accumulatedTradingVolume}]`, 自 2010-03-11 起, 只含日盘
- `FUT` = 近月 (到期自动换月)

### krxviz (夜盘; 只 HTTPS, http 308 跳转)

- `https://krxviz.com/api/futures/k200` 一份 JSON:
  - `night`: `price` / `open` / `high` / `low` / `ref` (基准 = 日盘收) / `vol` / `oi` / `code` (合约, 如 A01612) / `base` (所属日 YYYYMMDD) / `last_hm` / `live` / `src` ("한국투자증권 Open API") / `intra: [{t: "HHMM", c, v}]` (当前这一场, 自 18:00 起, 过零点不带日期)
  - `intra` / `intra_date`: 当日日盘 1m (转 Naver)
  - `days`: 日 K (转 Naver)
- `https://krxviz.com/api/futures/k200/hist`: 日 K 全史 (2010 起)

## 走 Naver + krxviz 时的历史合成

沿用现有机制 (各级 K 只并不删 + foreign_compose: 1m 原根原样, 其余锚点间按墙钟线性插值):

- 早于约 7 个交易日: 只有日 K → 日收之间线性插值 (同其他外盘超出 1023 根后).
- 近约 7 个交易日: 日盘 = 1m 原根; 夜盘无源可补 → 插值, 次日开盘处接回原根.
- 接入以后: 程序开着的夜盘 = 1m 原根; 没开的那晚永远只有插值.

对接要点:

- Naver 分钟时戳 = 起始 KST → 标号 (结束时刻) 北京时间: +1 分, −1 小时.
- krxviz `t` 只有 HHMM: 过零点按 `base` + 1 日; 只有收 → 开 / 高 / 低 = 收 (同全球指数分时).
- 日 K 收盘时刻 (ForeignDef::close) = 15:45 KST = 北京 14:45.
- 换月日 Naver `FUT` 与 krxviz `code` 换月时点可能不一, 有一点基差跳动.
- 客户端: 现 sina::Client 只有明文 HTTP; krxviz 须 TLS (项目里 gui/task_agent/Llm.cpp 有 beast + ssl 的写法).

## 选择

- 长期可靠: KIS (有韩国账户) 或 IB (有 IB 账户; 先核实夜盘).
- 不开户: Naver (日盘) + krxviz (夜盘), krxviz 失效时夜盘退化为插值.
