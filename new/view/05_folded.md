[已折叠] [#3] view 特征 exprs=[bar.15m.amt_todz_5d, TsMeanRoll(bar.15m.amt_todz_5d, d=12), bar.1d.mv_cs, amt_rev_v3, TsMeanRoll(bar.15m.amt_todz_5d, d)], from=2025-06-01
- E1 bar.15m.amt_todz_5d: rIC (原向) -0.0287 · 方差主要在日内 (47%) · 隔 1 日自相关 0.204
- E2 TsMeanRoll(bar.15m.amt_todz_5d, d=12): rIC -0.0315 · 方差主要在资产间 (44%) · 隔 1 日自相关 0.418
- E3 bar.1d.mv_cs: rIC -0.0041 · 方差主要在资产间 (97%) · 隔 1 日自相关 0.998
- E4 amt_rev_v3 (根式, 截面秩): rIC 0.0315
- 两两相关: E1–E2 0.781 · E1–E3 -0.087 · E2–E3 -0.112 · E2–E4 -1.000
- E5 TsMeanRoll(bar.15m.amt_todz_5d, d): 没算成 (裸键 d)

[已折叠] [#15] view 因子 factor=amt_rev_v3, from=2025-06-01, side=top, tod=09:30-14:00
- 分层: 全期 mono 0.874 · rIC 0.0315 · 每期毛多空 +6.12bp; 尾部越极端越强 (最极端 5% 毛多空 +13.04bp)
- 弱处: 14:00–15:00 mono 0.402 · 竞价 0.211 · 2025-08 / 2026-03 mono < 0 · bar.1d.mv_cs 高 1/3 mono 0.302 (低 1/3 0.921)
- 影子: 剥全部基准 rIC 0.0315 → 0.0168; 单剥吃得最多的是近 5 行收益 (剩 0.0204) 与 E1 bar.15m.ofi_imb_30 (剩 0.0187)
- 持仓 G20: 开仓前 8 行 -41.2bp (反转) → 持有期末 +4.9bp · 段判对率 53% · 偏向近跌停 (提升 3.22) / 大跌 (2.53)
- E2 bar.15m.nonexist: 没算成

[已折叠] [#34] view 因子 factor=CsRank(bar.15m.nonexist) — 没做成: 没有叶 bar.15m.nonexist
