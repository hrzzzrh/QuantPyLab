# 指数估值 (index_valuation / index_valuation_csindex)

规模指数估值数据，两套口径并存。**绝对阈值必须绑定口径**：两套序列重叠期相关系数 0.969，但中证口径系统性高约 8.6%，2011—2012 年一度高 22%—32%（见 `investigation/macro/沪深300_PE择时研究_2026年11月22日.md`）。

## 1. 两套口径对比

| 项目 | `index_valuation`（乐咕） | `index_valuation_csindex`（中证官方） |
| :--- | :--- | :--- |
| 频率 | **月频** | **日频** |
| 起始 | 2005-01（各指数自其可得起点） | 价格自 2002 起可回溯；**滚动市盈率 2011-06-28 起有值** |
| 覆盖指数 | 15 个规模指数全量 | 11 个（中证官网不发布深证/国证 399xxx 系列） |
| 估值字段 | 静态/滚动 PE 的等权、整体法、中位数；PB 的整体法、等权、中位数 | 仅滚动市盈率（单一口径） |
| 同步命令 | `sync-index-valuation --source legulegu` | `sync-index-valuation --source csindex` |

## 2. 覆盖指数

| 代码 | 名称 | 乐咕 | 中证 |
| :--- | :--- | :--- | :--- |
| 000300.SH | 沪深300 | 2005-04 起 260 行 | 2002-01 起 6037 行 |
| 000016.SH | 上证50 | 2005-01 起 263 行 | 5561 行 |
| 000905.SH | 中证500 | 2007-01 起 239 行 | 5318 行 |
| 000852.SH | 中证1000 | 2014-10 起 146 行 | 5317 行 |
| 000906.SH | 中证800 | 2007-01 起 239 行 | 5318 行 |
| 000903.SH | 中证100 | 2006-05 起 247 行 | 5801 行 |
| 000010.SH | 上证180 | 2005-01 起 263 行 | 5928 行 |
| 000009.SH | 上证380 | 2010-11 起 193 行 | 5561 行 |
| 399673.SZ | 创业板50 | 2009-10 起 206 行 | 不发布 |
| 399330.SZ | 深证100 | 2009-09 起 207 行 | 不发布 |
| 399303.SZ | 国证2000 | 2014-03 起 153 行 | 不发布 |
| 399006.SZ | 创业板指 | 2010-06 起 198 行 | 不发布 |
| 000688.SH | 科创50 | 2020-07 起 77 行 | 1671 行 |
| 000510.SH | 中证A500 | 2024-09 起 27 行 | 5315 行（发布前回溯） |
| 930050.CSI | 中证A50 | 2024-01 起 35 行 | 2890 行（发布前回溯） |

行数为 2026-11-25 首次全量同步实测值。

## 3. 字段定义 — `index_valuation`（乐咕）

| 序号 | 字段名 | 类型 | 说明 | 样例值 |
| :--- | :--- | :--- | :--- | :--- |
| 1 | `date` | DATE | 月末估值日；当月为滚动快照（取当月最新交易日） | 2026-10-31 |
| 2 | `index_code` | VARCHAR | 指数代码 | 000300.SH |
| 3 | `close` | DOUBLE | 指数收盘点位 | 3963.82 |
| 4 | `lyr_pe_equal` | DOUBLE | 静态市盈率（等权，源 `lyrPe`） | 25.1 |
| 5 | `lyr_pe` | DOUBLE | 静态市盈率（整体法，源 `addLyrPe`） | 14.2 |
| 6 | `lyr_pe_median` | DOUBLE | 静态市盈率中位数（源 `middleLyrPe`） | 23.5 |
| 7 | `ttm_pe_equal` | DOUBLE | 滚动市盈率（等权，源 `ttmPe`） | 24.8 |
| 8 | `ttm_pe` | DOUBLE | 滚动市盈率（整体法，源 `addTtmPe`） | 13.9 |
| 9 | `ttm_pe_median` | DOUBLE | 滚动市盈率中位数（源 `middleTtmPe`） | 23.1 |
| 10 | `pb` | DOUBLE | 市净率（整体法，源 `addPb`） | 1.45 |
| 11 | `pb_equal` | DOUBLE | 等权市净率（源 `pb`） | 2.10 |
| 12 | `pb_median` | DOUBLE | 市净率中位数（源 `middlePb`） | 1.92 |
| 13 | `source` | VARCHAR | 固定 `legulegu` | legulegu |
| 14 | `updated_at` | TIMESTAMP | 入库时间 | 2026-11-25 13:23:23 |

字段映射要点：源字段带 `add` 前缀为**整体法（市值加权）**，不带前缀为**等权**，`middle` 前缀为**中位数**。

## 4. 字段定义 — `index_valuation_csindex`（中证）

| 序号 | 字段名 | 类型 | 说明 | 样例值 |
| :--- | :--- | :--- | :--- | :--- |
| 1 | `date` | DATE | 交易日 | 2026-11-24 |
| 2 | `index_code` | VARCHAR | 指数代码 | 000300.SH |
| 3 | `close` | DOUBLE | 收盘点位 | 3963.82 |
| 4 | `volume` | DOUBLE | 成交量（股） | 19738123000 |
| 5 | `amount` | DOUBLE | 成交金额（**亿元**，未换算为元） | 5068.66 |
| 6 | `sample_count` | DOUBLE | 样本数量 | 300 |
| 7 | `rolling_pe` | DOUBLE | 滚动市盈率（官方口径，2011-06-28 起非空） | 13.06 |
| 8 | `source` | VARCHAR | 固定 `csindex` | csindex |
| 9 | `updated_at` | TIMESTAMP | 入库时间 | 2026-11-25 13:15:33 |

## 5. 数据来源与已知陷阱

- **乐咕**：直连 `https://legulegu.com/api/stockdata/index-basic-pe[/pb]`，`token = md5(当天日期)` + 页面 CSRF。站点对高频访问敏感，实测约 250 次请求后 IP 会被网关返回 504，采集器强制 2 秒节流与退避重试。
- **中证**：`ak.stock_zh_index_hist_csindex`（中证指数官网 xls）。
- **占位行**：中证接口在请求起始日早于可得数据（或起始日非交易日）时，会回填一行以「请求起始日」为日期的占位记录（内容与首条真实记录相同）。采集器始终以 19900101 请求，使占位行落在 1990-01-01 并被丢弃，再在本地按用户 `--start-date` 过滤。
- **深证/国证无中证口径**：`399xxx` 系列中证官网不发布估值，`--source csindex` 会跳过并记录 INFO 日志，不记为失败。
- **早期数据为回溯计算**：中证 A500（000510）与中证 A50（930050）在指数发布前已有估值，属于回溯编制，不能当作实时可得信息用于历史模拟。
- **月频限制**：乐咕口径无日频版本，需要日频信号只能用中证口径（2011-06 起）。月频落库按自然月去重，同一月份多次同步只保留日期最新的一行（当月为滚动快照，不保证是月末）。

## 6. 查询示例

```sql
-- 两套口径并列对比（阈值必须绑定 source）
SELECT c.date, c.rolling_pe AS csindex_pe, l.ttm_pe AS legulegu_pe
FROM index_valuation_csindex c
LEFT JOIN index_valuation l
  ON l.index_code = c.index_code
 AND date_trunc('month', c.date) = date_trunc('month', l.date)
WHERE c.index_code = '000300.SH' AND c.date >= DATE '2026-01-01'
ORDER BY c.date;

-- 当前各指数估值水平（乐咕最新一期）
SELECT index_code, date, ttm_pe, ttm_pe_median, pb
FROM index_valuation
QUALIFY row_number() OVER (PARTITION BY index_code ORDER BY date DESC) = 1
ORDER BY index_code;
```
