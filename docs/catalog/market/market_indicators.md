# 市场温度与情绪指标

8 个视图承载全市场估值温度、股息率、底部风险、情绪拥挤度、赚钱效应、两融、宏观与基金仓位。

## 1. 视图总览

| 视图 | 分区键 `symbol=` | 序列数 | 频率 | 最早 | 数据源 | 同步分组 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `market_valuation` | 序列名 | 9 | 月频（科创板日频） | 1997-12 | 乐咕 | `valuation` |
| `dividend_yield` | `a_share` / `hsi` | 2 | 日频 / 月频 | 1973-05 | 乐咕 | `dividend` |
| `market_bottom` | 序列名 | 9 | 日频 | 2004-12 | 乐咕 | `bottom` |
| `market_sentiment` | 序列名 | 8 | 日频 | 2011-09 | 乐咕 | `sentiment` |
| `market_activity_snapshot` | `market` | 1 | 每日快照 | 2026-11-25 | 乐咕 | `activity` |
| `margin_trading` | `SSE` / `SZSE` | 2 | 日频 | 2010-03 | 交易所（经 akshare/金十转载） | `margin` |
| `macro_indicator` | `m1_ppi` / `m2_gdp` | 2 | 月频 / 年频 | 1952 | 乐咕 | `macro` |
| `fund_position` | `equity_fund` / `flexible_fund` | 2 | 周频 | 2017-12 | 乐咕 | `fund` |

分区键由视图从文件名 `symbol=xxx` 提取为 `symbol` 列。同一视图内不同序列字段不同，缺失字段为 `NULL`（schema 预声明提供默认值），查询时务必按 `symbol` 过滤。

`source` 列记录**抓取通道**（`akshare` / `legulegu` / `sse` / `szse`），不是最终上游站点：标为 `akshare` 的序列底层仍访问乐咕乐股，标为 `sse` / `szse` 的两融由金十数据中心转载交易所披露值。做跨源比较时应以本文各节标注的最终上游为准。

## 2. `market_valuation` — 全市场估值温度

| 序列 | 内容 | 频率 |
| :--- | :--- | :--- |
| `sh_pe` / `sz_pe` / `cyb_pe` | 上证/深证/创业板平均市盈率（字段 `market`, `close`, `pe`） | 月频 |
| `sh_pb` / `sz_pb` / `cyb_pb` | 平均市净率（`pb`, `pb_equal`, `pb_median`） | 月频 |
| `kcb_pe` | 科创板市盈率（`pe`, `quantile_in_all_history`, `quantile_in_recent_10y`，自带分位） | 日频 |
| `all_a_pe` | 全A 等权/中位数 PE：`middle_pe_ttm`, `average_pe_ttm`, `middle_pe_lyr`, `average_pe_lyr` + 6 个分位 | 月频 |
| `all_a_pb` | 全A 等权/中位数 PB：`middle_pb`, `equal_weight_average_pb` + 4 个分位 | 月频 |

注意：`quantile_*` 系列是**分位值（0—1 或百分数，以源值为准）**，由乐咕直接提供，不是本项目计算。

## 3. `dividend_yield` — 股息率

| 序列 | 内容 | 频率/历史 |
| :--- | :--- | :--- |
| `a_share` | A股股息率（`dividend_yield`） | 日频，2005-01 起 5316 行 |
| `hsi` | 恒生指数股息率 | 月频，1973-05 起 642 行 |

口径提示：乐咕另有按板块拆分的等权 TTM 股息率（字段 `addDvTtm`），与本表经 akshare 封装的乐咕口径不同，未混用。

## 4. `market_bottom` — 底部与风险

| 序列 | 关键字段 | 说明 |
| :--- | :--- | :--- |
| `equity_bond_spread` | `close`, `spread`, `spread_ma` | 股债利差及其 5 日均线，日频 2005-04 起 |
| `buffett` | `close`, `total_market_cap`, `gdp`, `market_cap_to_gdp` | 巴菲特指标，日频；`total_market_cap` 与 `gdp` 单位为**亿元** |
| `mktcap_deposit` | `ratio`, `mid`, `upper`, `lower`, `hs300_close` | A股总市值/存款比 + 回归通道 |
| `risk_premium_all_a` | `close`, `risk_premium` | 全A 风险溢价，日频 2006-03 起 5011 行 |
| `risk_premium_hs300` | 同上 | 沪深300 风险溢价 |
| `risk_premium_sz50` | 同上 | 上证50 风险溢价 |
| `risk_premium_hs300_ex_fin` | 同上 | 沪深300（剔除金融）风险溢价 |
| `etf300_ratio` | `etf_nav_mv`, `float_mv`, `free_float_mv`, `total_mv`, `ratio`, `hs300_close` | 头部 300ETF 占沪深300流通市值比；四个 `*_mv` 单位为**亿元** |
| `below_net_asset` | `below_net_asset`, `total_company`, `below_net_asset_ratio` | 破净股家数与占比 |

港股风险溢价（乐咕 `risk-premium/hsi`）只有 231 行月频且 2024-04-30 停更，**未收录**。

## 5. `market_sentiment` — 情绪与拥挤度

| 序列 | 关键字段 | 历史 |
| :--- | :--- | :--- |
| `congestion_all` / `congestion_sz` / `congestion_cyb` | `congestion`, `congestion_percent`, `top5_amount`, `total_amount`, `top5_amount_yi`, `total_amount_yi` | 2011-09 起约 3690 行；`*_amount` 单位为**千元**，`*_amount_yi` 单位为**亿元**（实测相差 1e5，已用全市场成交额交叉验证） |
| `turnover` | `turnover_1d`, `turnover_7d`, `turnover_30d` + 各指数收盘 | 2023-11 起 726 行（**历史短**） |
| `limit_up` | 涨停/跌停/炸板家数（`u_total_stock`, `d_total_stock`, `z_total_stock`）、行业分布、`limit_times`, `open_times`, `total_fd_amount`, 各指数收盘 | 2020-02 起 1654 行 |
| `high_low` | `high20/low20`, `high60/low60`, `high120/low120` | 2024-11 起 500 行（**历史短**） |
| `kdj` | `k`, `d`, `j`（末行可能只有 `close`） | 2024-11 起 500 行（**历史短**） |
| `small_cap_crowding` | `pb_rate`, `turnover_rate`, `index_code` | 2022-11 起 967 行 |

字段单位提醒：`limit_up` 的 `avg_first_time` / `avg_last_time` 是**毫秒时间戳**，不是日期。

## 6. `market_activity_snapshot` — 赚钱效应

宽表，**每个交易日一行**（按 `date` 去重，取当日最近一次快照；`snapshot_time` 保留最近快照时间）：

| 字段 | 说明 |
| :--- | :--- |
| `snapshot_time` | 当日最近一次快照时间戳 |
| `up_count` / `down_count` / `flat_count` / `suspended_count` | 涨/跌/平/停牌家数 |
| `limit_up_count` / `real_limit_up_count` / `st_limit_up_count` | 涨停/真实涨停/ST 涨停家数 |
| `limit_down_count` / `real_limit_down_count` / `st_limit_down_count` | 跌停同类 |
| `activity` | 活跃度（VARCHAR，源格式如 `52.39%`） |

**这是唯一没有历史的指标**：接口只返回当日快照，历史靠每日运行逐步累积。

## 7. `margin_trading` — 沪深两融

| 字段 | 说明 |
| :--- | :--- |
| `date` | 交易日 |
| `market` | `SSE` / `SZSE`（与分区键一致） |
| `financing_buy` | 融资买入额 |
| `financing_balance` | 融资余额 |
| `short_sell_volume` | 融券卖出量 |
| `short_balance_volume` | 融券余量 |
| `short_balance` | 融券余额 |
| `margin_total_balance` | 融资融券余额 |
| `source` | `sse` / `szse`（抓取通道标识） |

- 信源：akshare `macro_china_market_margin_sh/sz` 实际读取金十数据中心 CDN（转载交易所披露值），并非交易所原始文件接口；`source` 仅标识沪深通道。
- 历史：2010-03-31 起，上交所 4027 行、深交所 3829 行。远长于乐咕（仅 500 天）。
- 深交所 `short_sell_volume` / `short_balance_volume` 自 2020-08-20 起为 NULL（源头不再提供），使用前须判空。
- **滞后约 2 周**：实测 2026-11-25 同步时最新数据为 2026-11-05。同步日志会输出滞后天数，不做补齐。

## 8. `macro_indicator`

| 序列 | 字段 | 频率/历史 |
| :--- | :--- | :--- |
| `m1_ppi` | `m1_minus_ppi`, `m1_yoy`, `ppi_yoy` | 月频，2000-01 起 322 期 |
| `m2_gdp` | `m2`, `gdp`, `m2_to_gdp`, `country` | 年频，1952—2023（**停更在 2023，数据陈旧**） |

## 9. `fund_position` — 基金仓位

| 序列 | 字段 | 频率/历史 |
| :--- | :--- | :--- |
| `equity_fund` | `position`, `close` | 周频，2017-12 起 462 行 |
| `flexible_fund` | 同上 | 周频，462 行 |

平衡混合型基金仓位（乐咕 `fund_balance_position_lg`）2025-12 起归零后断更，**未收录**。

## 10. 已知局限

1. **多序列混表**：同一视图内不同序列字段不同，查询必须带 `symbol` 条件，否则会读到大量 `NULL` 列。
2. **短历史序列**：`turnover`（2023-11）、`high_low` 与 `kdj`（2024-11）不适合做长周期分位或回测。
3. **月频序列**：`market_valuation` 与 `dividend_yield/hsi` 为月频，无法做日频信号。月频落库按自然月去重，同一月份只保留最新一行（当月为滚动快照，不保证是月末）。
4. **`m2_gdp` 停在 2023**，引用前需确认时效。
5. **口径不可混用**：乐咕、中证、交易所三套口径的绝对水平不同，跨源比较时必须标注来源。

### 10.1 源头停更的序列（2026-11-25 审计）

乐咕部分接口在数据停更后仍返回「日期推进、数值为 null」的行。采集器已做尾部空行裁剪
（`partition_merge.save_incremental`），因此分区最后日期等于**最后有效数据日**，
不再虚报新鲜度。但源头本身确实停更：

| 序列 | 最后有效值 | 滞后 | 使用建议 |
| :--- | :--- | ---: | :--- |
| `market_bottom/mktcap_deposit` | 2025-12-23 | 337 天 | 当前不可用于择时判断 |
| `market_bottom/etf300_ratio` | 2026-07-27 | 121 天 | 仅作历史研究 |
| `market_sentiment/congestion_*` | 2026-09-07 | 79 天 | 仅作历史研究，勿当「当前拥挤度」 |
| `market_bottom/risk_premium_hs300` | 2026-10-13 | 43 天 | 可短期使用，需标注 |
| `macro_indicator/m2_gdp` | 2023-12-31 | 1060 天 | 不可用 |

判读前务必先查 `MAX(date)` 与最新有效值是否同日，方法见 `workspace/market_bottom_research/audit_staleness.py`（临时复现脚本，不随仓库保证、未纳入版本管理）。

## 11. 查询示例

```sql
-- 当前市场温度：拥挤度 + 破净率 + 股债利差最新值
SELECT 'congestion' AS metric, date, congestion AS value
FROM market_sentiment WHERE symbol = 'congestion_all'
QUALIFY row_number() OVER (ORDER BY date DESC) = 1
UNION ALL
SELECT 'below_net_asset', date, below_net_asset_ratio
FROM market_bottom WHERE symbol = 'below_net_asset'
QUALIFY row_number() OVER (ORDER BY date DESC) = 1;

-- 两融余额近一年走势（两市合计）
SELECT date, SUM(margin_total_balance) AS total
FROM margin_trading
WHERE date >= DATE '2025-11-01'
GROUP BY date ORDER BY date;
```

## 12. 同步方式

```bash
uv run main.py sync-market-indicators --group bottom --group sentiment
uv run main.py sync-market-indicators --group margin      # 不依赖乐咕
uv run main.py sync-market-indicators --force-all         # 整段重抓（不能与 --start-date 同用）
```

`--group activity` 忽略 `--force-all`（快照历史只能逐日累积，覆盖不可恢复）。乐咕通道（直连 + akshare 封装）统一串行 + 2 秒节流；详细参数与限流说明见 `docs/usage.md` 的「3.2.3 市场指标同步」。
