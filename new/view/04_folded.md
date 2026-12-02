[已折叠] [#3] view 特征 exprs=[bar.15m.amt_todz_5d, TsMeanRoll(bar.15m.amt_todz_5d, d=12), bar.1d.mv_cs], from=2025-06-01
- E1 bar.15m.amt_todz_5d: raw · 有效 97% · 零值 6.1% · 方差主要在日内 (47%) · 日内中位数摆幅大 (-0.41 ~ 0.66) · 半衰期 75 分钟 (5 行) · 隔 1 日 ACF 0.20
- E2 TsMeanRoll(bar.15m.amt_todz_5d, d=12): raw · 有效 97% · 方差主要在资产间 (44%) · 半衰期 3.5 小时 (14 行) · 隔 1 日 ACF 0.42 · 平稳段 52%
- E3 bar.1d.mv_cs: rank · 有效 100% · 方差主要在资产间 (97%) · 日内恒值
- 相关: E1–E2 0.8@+6 · E1–E3 -0.1@0 · E2–E3 -0.1@0

[已折叠] [#15] view 因子 factor=amt_rev_v3, exprs=[bar.15m.ofi_imb_30, bar.1d.mv_cs, bar.15m.nonexist], from=2025-06-01
- 收益: 全期 mono 0.874 · rIC 0.0315 · 每期毛多空 +6.12bp · 净多空 +2.09bp (T+2 年化最高, 即本会话持有期); 尾部越极端越强 (最极端 5% 毛多空 +13.04bp)
- 弱处: 14:00–15:00 mono 0.402 · 竞价 0.211 · 2025-08 / 2026-03 mono < 0 · E2 bar.1d.mv_cs 高 1/3 rIC 0.010 (低 1/3 0.043)
- 影子: 剥全部参照 rIC 0.0315 → 0.0168; 单剥吃得最多的是近 5 行收益 (剩 0.0204) 与 E1 bar.15m.ofi_imb_30 (剩 0.0187)
- 持仓: 两端对称反转 (G20 开仓前 2 小时 -41.2bp → 期末 +4.9bp; G1 +38.6bp → -6.8bp) · G20 偏向近跌停 (提升 3.22), G1 偏向近涨停 (3.05) · 前 1% 加 N 0.4 缓冲净多头最高 +7.9bp
- E3 bar.15m.nonexist: 没算成

[已折叠] [#34] view 因子 factor=CsRank(bar.15m.nonexist) — 没做成: 没有叶 bar.15m.nonexist
