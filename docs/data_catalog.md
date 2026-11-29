# QuantPyLab 数据资产目录 (Data Catalog)

本项目的数据资产说明书已按模块拆分，以提供更清晰的字段定义和维护体验。

## 1. 视图关系图 (View Relationships)
下图展示了系统内部视图之间的自动推导依赖关系：

```plantuml
@startuml
skinparam componentStyle uml2
title DuckDB View Dependencies

[daily_kline]
[etf_kline]
[fin_balance_sheet]
[fin_cashflow_statement]
[fin_income_statement]
[fin_indicator]
[fin_ttm]
[share_capital]
[holder_number]
[industry_classification_sw]
[v_daily_valuation]
[index_valuation]
[index_valuation_csindex]
[market_valuation]
[dividend_yield]
[market_bottom]
[market_sentiment]
[market_activity_snapshot]
[margin_trading]
[macro_indicator]
[fund_position]
[daily_kline] --> [v_daily_valuation]
[share_capital] --> [v_daily_valuation]
[fin_ttm] --> [v_daily_valuation]
[fin_balance_sheet] --> [v_daily_valuation]
@enduml
```

## 2. 详细资产分类

### 基础与行情数据 (Market Data)
- **[股票基础信息 (stocks)](catalog/market/stocks.md)**: 包含股票代码、名称、行业、地域等基础索引。
- **[ETF基金基础信息 (etfs)](catalog/market/etfs.md)**: 包含ETF代码、名称、类型等基础索引。
- **[日线行情 (daily_kline)](catalog/market/daily_kline.md)**: 每日价格、成交量及复权因子。
- **[ETF日线行情 (etf_kline)](catalog/market/etf_kline.md)**: ETF每日价格、成交量及复权因子。
- **[股本变动 (share_capital)](catalog/market/share_capital.md)**: 历史股本变更记录。
- **[股东人数 (holder_number)](catalog/market/holder_number.md)**: 股东户数历史（含统计截止日与公告日期双口径）。
- **[申万历史行业分类 (industry_classification_sw)](catalog/market/industry_classification_sw.md)**: 按生效日期保存个股行业分类变动历史。

### 财务数据 (Financial Data)
- **[财务报表 (三大会计报表)](catalog/financial/financial_statements.md)**: 包含资产负债表、利润表、现金流量表的原始数据字段。
- **[财务指标 (高阶计算因子)](catalog/financial/financial_indicators.md)**: 包含由东财提供的 140+ 项专业财务指标。
- **[滚动财务 (TTM 估值分母)](catalog/financial/valuation_ttm.md)**: 包含自主计算的滚动十二个月 (TTM) 数据，专门用于估值还原。

### 分析视图 (Analytical Views)
- **[估值分析视图 (v_daily_valuation)](catalog/analysis/valuation_views.md)**: 整合了价格、复权因子、股本、TTM 财务数据，提供无穿越的实时估值指标。

### 市场指标 (Market Indicators)
- **[指数估值 (index_valuation / index_valuation_csindex)](catalog/market/index_valuation.md)**: 规模指数 PE/PB，乐咕月频（2005 起）与中证官方日频（滚动 PE 自 2011-06 起）两套口径并存。
- **[市场温度与情绪 (market_valuation / dividend_yield / market_bottom / market_sentiment / market_activity_snapshot / margin_trading / macro_indicator / fund_position)](catalog/market/market_indicators.md)**: 全市场估值温度、股息率、底部风险、情绪拥挤度、赚钱效应快照、沪深两融、M1-PPI 与 M2/GDP、基金仓位。

## 3. 计算规范
- 所有金额单位如无特殊说明，均为 **元 (CNY)**。
- 比例指标单位通常为 **%**。
- 日期格式统一为 **YYYYMMDD**。
