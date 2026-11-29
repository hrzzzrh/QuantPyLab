# 项目操作手册

本文档提供 QuantPyLab 命令行工具 `main.py` 的详细操作指南。所有指令均遵循 **“动作-对象”** 命名规范。

## 1. 基础命令结构
格式：`uv run main.py <subcommand> [options]`

### 通用参数 (Common Options)
- `--symbol CODE`: 指定单只股票。支持 6 位纯数字代码 (如 `600519`)。
  - **单股模式**: 绕过披露日历等全局筛选逻辑，强制对该 symbol 执行同步流程。
- `--force-all`: 强制全量扫描。忽略增量判断逻辑，对所有股票执行操作。

---

## 2. 增量同步策略

本项目根据数据特性采取不同的增量同步策略，以平衡数据一致性与传输效率：

| 数据类别 | 抓取策略 | 存储策略 | 逻辑说明 |
| :--- | :--- | :--- | :--- |
| **财务报表/指标** | **单股全量抓取** | **增量合并 (Upsert)** | 抓取该股所有历史年度数据；存储时按 `report_date` 合并去重。 |
| **TTM 计算** | **全量重算** | **全量覆盖** | 基于该股所有历史报表重新计算所有报告期的 TTM 并刷新本地分片。 |
| **股本变动** | **本地增量过滤** | **增量合并 (Upsert)** | **全量抓取+本地过滤**: 抓取新浪全量历史，仅保存本地最新 `change_date` 之后的数据。另通过 `metadata.db` 的 `sync_status` 表记录每股最后同步成功日期，当日已同步的股票在批量模式下自动跳过 (重跑只补失败的)。 |
| **日线 K 线** | **真增量抓取** | **增量合并 (Upsert)** | **自动续传**: 在市股票当前使用新浪 KLC 路径；退市股票优先使用新浪 KLC 全量重建，失败时改用腾讯 `newfqkline` 整股重建。新增/重建起始日不早于 `2010-01-01`，已有更早 canonical 数据不主动清理。全量迁移使用 `migrate-kline-source`，canonical 晋级使用 `promote-kline-staging`。 |

## 3. 命令详解

### 3.1 全量同步 (`sync-all`)
一键执行全流程同步流水线。
- **执行顺序**: `stocks` (名单 diff + 退市清单合并) -> `metadata` (行业/上市日期) -> `indicators` -> `financial` (含超期公告日期官方二次核验) -> `ttm` -> `share` -> `holder` -> `kline`
- **行业历史**: `sync-industry-history` 是独立的全量快照同步命令，目前不纳入 `sync-all`；它使用申万计入日期保存历史分类，默认当天成功后跳过。
- **示例**: `uv run main.py sync-all`
- **单股示例**: `uv run main.py sync-all --symbol 600519` (强制刷新该股所有财务数据并增量补全行情; 名单与元数据为全市场操作, 单股模式跳过)

### 3.2 基础同步命令
| 子命令 | 说明 | 增量逻辑 | 特有参数 |
| :--- | :--- | :--- | :--- |
| `sync-stocks` | 同步 A 股全量代码与名称 | **差量 diff**: 新增插入、存量更新名称、消失标记退市 (is_active=0)；随后**合并沪深退市股清单** (补齐历史退市股, 重建场景必需)；last_trade_date 由退市股 K 线重建流程写入 | 无 |
| `sync-metadata` | 同步行业、上市日期等元数据 | 自动识别缺失字段补全；行业由雪球个股资料补全，上市日期由雪球→东财→巨潮→新浪 KLC 兜底；`area` 保留现有值，不再主动补全或覆盖 | `--industry`, `--list-info` |
| `sync-industry-history` | 同步申万个股行业分类历史 | 全量快照校验后按股票分区覆盖 | `[--force-refresh]` |
| `sync-financial` | 同步财务三报表原始数据 | 披露日历驱动 + 孤儿股补全；保存后统一四源最早公告日期，并对超期日期查询巨潮/北交所官方公告，修正后立即重算该股票 TTM；官方核验失败会记录待重试状态 | 无 |
| `sync-indicators`| 同步东财计算指标 | 披露日历驱动 + 孤儿股补全；入库后统一四源日期并触发 TTM 重算；日期协调或 TTM 失败会记录待重试状态 | 无 |
| `calc-ttm` | 计算 TTM 滚动财务数据 | **差异驱动**: 校验最近 5 季数据齐全后补算，并优先重试 `financial_ttm_pending`。候选集以数据湖实际存在的报表为准 (含孤儿股/退市股)，不依赖 stocks 表 | 无 |
| `sync-share` | 同步股本变动 (新浪源) | **本地增量**: 从本地最大日期后补全；默认批量模式跳过当日已同步股票 (见 `sync_status` 表)，`--symbol`/`--force-all` 强制绕过 | `--start-date` |
| `sync-holder` | 同步股东人数 (东财个股明细主源) | **本地增量**: 补本地缺失季度（含中部缺口；下界为个股上市日期，东财已跟上前一季度时上界为最新统计截止日，明显滞后时放宽到最近完整季度），东财行优先；本地已有数据且无新增时仍记成功，默认批量模式仅覆盖在市股并跳过当日已同步股票 (见 `sync_status` 表)，`--symbol`/`--force-all` 强制绕过；东财缺数股 (A+B/A+H/CDR 等约 48 只) 自动回退巨潮季度统计补齐 (`source` 打标)，不设失败台账，重跑即重试 | `--start-date` |
| `sync-kline` | 同步日线行情 | **自动续传**: 在市股票从本地最大日期+1同步；起始日自动限制为 `2010-01-01`；无行情响应使用独立的 `kline_daily_no_data` 当日冷却标记；**退市股 (is_active=0) 优先使用新浪 KLC 全量重建，失败时改用腾讯 `newfqkline` 整股重建** (单一复权口径, 完成后写 sync_status 跳过) | `--start-date` |
| `migrate-kline-source` | staging 验证全部股票 K 线数据源 | **仅写 staging**: 默认选取 20 只分层样本，起始日不早于 `2010-01-01`；最后交易日在最低日期前的退市股票不纳入目标；在市股票使用新浪 KLC；退市股票新浪 KLC 失败时整股 fallback 到腾讯 `newfqkline`；共享质量门禁、`source_used`、`weekend_rows_filtered` 和 `known_bad_rows_filtered` 记录实际来源及清洗证据，旧本地数据不参与验收；本阶段不替换 canonical 分区 | `--source sina-klc`, `--symbol`, `--limit`, `--all-stocks`, `--start-date`, `--end-date`, `--stage-only`, `--dry-run`, `--resume`, `--recover-stale-lock` |
| `promote-kline-staging` | 将已验收 K 线 staging 晋级到 canonical | 校验 schema 6、目标摘要、每个 staged Parquet 的摘要和质量后，逐 symbol 原子替换；默认保留 backup；`--resume` 恢复 promotion run；`--dry-run` 只校验；晋级与 `sync-kline`/`sync-all` 使用共享 canonical 写锁 | `--run-id`, `--symbol`, `--dry-run`, `--resume`, `--recover-stale-lock` |
| `rollback-kline-promotion` | 回滚指定 K 线 canonical 晋级 | 按指定 promotion run 的 backup 恢复已 committed 或 `rollback-required` 分区；失败时保留 backup 和临时文件 | `--run-id` |
| `sync-etf-list` | 同步场内交易基金列表 | 每次清空并重建 etfs 表 | 无 |
| `sync-etf-kline` | 同步ETF日线行情 | **自动续传**: 从本地最大日期后补全 | `--start-date` |

### 3.2.1 K 线数据源 staging (`migrate-kline-source`)

本命令当前只执行安全 staging，不修改 `data/warehouse/daily_kline/` 下的 canonical 分区，也不切换 `sync-kline` 默认数据源。目标股票包含在市和退市股票；所有 staging 产物位于 warehouse 下的 `.migrations/kline-source/<RUN_ID>/`，包括冻结的 symbol 清单、逐股状态、实际 `source_used` 和来源数据质量摘要。在市股票不降级腾讯；退市股票禁止新浪历史与腾讯尾段拼接，只在新浪整段失败时切换腾讯整段重建。schema 6 的 `run.json` 保存 `target_count` 与 `target_symbols_sha256`，用于校验 manifest 未被截断；空 manifest、股票数量或摘要不一致时拒绝 resume。缺少历史目标证据的旧 run 不自动从当前 manifest 补齐，需新建 run。旧 canonical 数据只保持原样，不参与日期、OHLCV 或复权因子比较。

```bash
# 默认 20 只分层样本，从 2010-01-01 起使用 Sina KLC raw + hfq 因子
uv run main.py migrate-kline-source --source sina-klc --limit 20 --start-date 20100101 --stage-only

# 只生成目标清单和 manifest，不请求网络
uv run main.py migrate-kline-source --source sina-klc --limit 20 --stage-only --dry-run

# 指定单只股票（必须存在于 stocks 表）
uv run main.py migrate-kline-source --source sina-klc --symbol 000011 --stage-only

# 全部股票（含退市股）
uv run main.py migrate-kline-source --source sina-klc --all-stocks --stage-only

# 固定结束日期，便于审计和复现；不指定时使用最近交易日
uv run main.py migrate-kline-source --source sina-klc --limit 20 --start-date 20100101 --end-date 20260814 --stage-only

# 进程中断后按 manifest 恢复未完成股票；使用 run.json 中冻结的起止日期；旧起始日早于 2010-01-01 的 run 不恢复，需新建 run
uv run main.py migrate-kline-source --source sina-klc --resume RUN_ID --stage-only
```

虽然本阶段不写 canonical，执行期间仍应暂停 launchd `sync-all` 和人工 `sync-kline`，因为新浪请求保护计数器是进程级状态，两个进程并行会叠加请求。命令会在股票之间保留现有的安全等待。若迁移锁因进程异常遗留，只有确认锁内 PID 已退出后才可使用 `--recover-stale-lock`，禁止直接删除锁文件。

### 3.2.2 K 线 staging 晋级 (`promote-kline-staging`)

晋级前必须确认 staging run 全部 `staged`、schema 6 目标摘要完整，并保持 launchd `sync-all` 和人工 `sync-kline` 暂停。默认同步代码已切换到 Sina KLC 主路径，因此在 canonical 晋级和灰度验收完成前不得恢复调度。

```bash
# 只校验全量 staging，不写 canonical
uv run main.py promote-kline-staging --run-id 20260814-220242-sina-klc-afb3443b --dry-run

# 先灰度晋级一只股票
uv run main.py promote-kline-staging --run-id 20260814-220242-sina-klc-afb3443b --symbol 600009

# 灰度或全量 promotion 中断后恢复
uv run main.py promote-kline-staging --run-id PROMOTION_RUN_ID --resume

# 灰度验收失败时按 promotion run 回滚
uv run main.py rollback-kline-promotion --run-id PROMOTION_RUN_ID
```

promotion 使用 `data/warehouse/.locks/daily-kline-write.lock` 与日常 K 线写入互斥。backup 在全量验收和观察期结束前不自动删除。
promotion run 的 `state/symbol=XXXXXX.json` 是逐股票崩溃恢复 journal，正常完成或失败 checkpoint 后会合并回 `manifest.csv`；成功回滚会清理对应 `rollback-temp`，backup 仍保留。

### 3.2.3 市场指标同步 (`sync-index-valuation` / `sync-market-indicators`)

把规模指数估值与市场温度/情绪/两融/宏观/基金仓位写入数据湖。两个命令都先拉取接口可得的历史，再在本地按日期合并（两融按本地 `MAX(date)` 增量）；月频序列按自然月去重，同一月份只保留最新一行。日频序列日常约 30 次请求，不会触发站点限流。

```bash
# 指数估值：15 个规模指数，乐咕月频 + 中证官方日频两条口径都写
uv run main.py sync-index-valuation

# 只要中证官方日频（滚动市盈率自 2011-06-28 起有值）
uv run main.py sync-index-valuation --source csindex

# 指定指数（可重复）
uv run main.py sync-index-valuation --index-code 000300.SH --index-code 000905.SH

# 市场指标：8 组全跑
uv run main.py sync-market-indicators

# 只跑两融（交易所披露值经 akshare/金十转载，2010-03 起，不依赖乐咕）
uv run main.py sync-market-indicators --group margin

# 指定分组 + 整段重抓
uv run main.py sync-market-indicators --group bottom --group sentiment --force-all
```

| 子命令 | 说明 | 增量逻辑 | 特有参数 |
| :--- | :--- | :--- | :--- |
| `sync-index-valuation` | 同步规模指数估值 | **全量拉取 + 本地按日期合并**；月频乐咕按自然月去重；`--force-all` 覆盖分区 | `--source legulegu\|csindex\|both`(默认 both)、`--index-code`(可重复)、`--start-date`、`--force-all` |
| `sync-market-indicators` | 同步市场指标（估值温度/股息/底部风险/情绪拥挤/赚钱效应/两融/宏观/基金仓位） | **全量拉取 + 本地按日期合并**；月频/年频按自然月/年去重；两融按本地 `MAX(date)` 增量；`--force-all` 覆盖分区 | `--group`(可重复, 缺省全部 8 组)、`--start-date`、`--force-all` |

`--force-all` 与 `--start-date` **互斥**：同时传入会直接报错退出，避免把分区截断到起始日之后。`--group activity`（逐日累积的赚钱效应快照）会忽略 `--force-all`，始终与本地历史合并，防止覆盖不可恢复的快照历史。

`--group` 与数据集的对应关系：

| 分组 | 视图 | 内容 | 数据源 |
| :--- | :--- | :--- | :--- |
| `valuation` | `market_valuation` | 上证/深证/创业板/科创板 PE·PB、全A 等权与中位数 PE·PB（含分位） | 乐咕 |
| `dividend` | `dividend_yield` | A股股息率（日频）、恒生指数股息率（月频） | 乐咕 |
| `bottom` | `market_bottom` | 股债利差、巴菲特指标、市值/存款比、风险溢价×4、300ETF占比、破净率 | 乐咕 |
| `sentiment` | `market_sentiment` | 大盘/深市/创业板拥挤度、换手率、涨停统计、创新高低、KDJ、小市值因子 | 乐咕 |
| `activity` | `market_activity_snapshot` | 赚钱效应（仅当日快照，逐日累积） | 乐咕 |
| `margin` | `margin_trading` | 上交所/深交所融资融券 | **交易所披露值（经 akshare/金十转载）** |
| `macro` | `macro_indicator` | M1-PPI 剪刀差、M2/GDP | 乐咕 |
| `fund` | `fund_position` | 股票型、灵活配置型基金仓位 | 乐咕 |

**限流约束（重要）**：乐咕对高频访问敏感，实测约 250 次请求后整个 IP 会被网关返回 504（站点本身可用）。因此乐咕通道（直连 API + akshare 乐咕封装）统一串行并共享 2 秒节流，直连通道对 429/502/503/504 做 10s→30s→60s 退避重试；`--source csindex` 与 `--group margin` 走官方/第三方聚合源，不受该限制。不要并发调用本命令。

### 2.3 开发工具命令
| 子命令 | 说明 | 参数 |
| :--- | :--- | :--- |
| `export-views` | 导出 DuckDB 视图 SQL 脚本 | `[--output]` (默认: `docs/view_definition.sql`) |
| `show-views` | 显示视图依赖拓扑图 | 无 |
| `rebuild-schemas` | 重建视图 schema 预声明缓存 | `[--dataset]` (默认: 全部) |
| `run-backtest` | 按 TOML 运行日频股票策略回测 | `--backtest-config PATH` |
| `list-backtest-strategies` | 列出已注册的日频回测策略 | 无 |
| `diagnose-factors` | 运行点时因子覆盖率、IC、分位收益和稳定性诊断 | `--factor-names`、`--start-date`、`--end-date`、`[--horizons]`、`[--quantile-count]`、`[--output]` |
| `evaluate-factor-experiments` | 按训练/验证/测试和 Walk-forward 评估候选因子实验 | `--research-config PATH`、`[--output]` |
| `train-factor-production-model` | 历史研究通过后锁定参数、按最新标签完整窗口重训权重并生成首次上线初始化目标 | `--research-config PATH`、`[--as-of-date DATE]`、`[--output]`；不连接券商、不自动下单 |
| `diagnose-factor-exposures` | 诊断因子实验的点时规模暴露 | `--backtest-config PATH`、`[--quantile-count]`、`[--output]` |
| `diagnose-factor-industry-exposures` | 审计因子实验的点时行业覆盖与暴露 | `--backtest-config PATH`、`[--output]`；使用 `industry_classification_sw` 按 `effective_date` ASOF 对齐，不使用 `stocks.industry` 回填 |
| `diagnose-factor-neutralization` | 对照因子实验的行业/规模残差化选股与暴露变化 | `--backtest-config PATH`、`[--quantile-count]`、`[--output]`；仅研究，不改变正式策略 |
| `diagnose-factor-constrained-selection` | 对照因子实验的行业/规模比例配额选股 | `--backtest-config PATH`、`[--quantile-count]`、`[--output]`；使用 Hamilton 最大余数法，仅研究 |
| `evaluate-factor-selection-variants` | 在同一成交与成本口径下比较基准、残差化和配额选股 | `--backtest-config PATH`、`[--evaluation-start-date]`、`[--evaluation-end-date]`、`[--quantile-count]`、`[--output]`；日期参数成对出现，显式区间才标记为锁定评估 |
| `evaluate-factor-marginal-contributions` | 在同一公共候选池和成交口径下比较完整组合、单因子与 leave-one-out 组合 | `--backtest-config PATH`、`--evaluation-start-date DATE`、`--evaluation-end-date DATE`、`[--output]`；仅支持正式多因子策略，日期参数成对出现 |
| `diagnose-factor-liquidity-capacity` | 审计正式多因子组合的点时流动性、订单参与率和简化容量 | `--backtest-config PATH`、`[--evaluation-start-date]`、`[--evaluation-end-date]`、`[--liquidity-lookback-days]`、`[--liquidity-bucket-count]`、`[--participation-limits]`、`[--output]`；仅支持正式多因子策略，日期参数成对出现 |

> **何时需要 `rebuild-schemas`**：视图采用 schema 预声明机制（见 4.4 节），schema 缓存为静态快照。当财务字段新增/变更（东财新增指标列、报表科目调整）或同步后出现 schema 相关错误时，必须执行 `uv run main.py rebuild-schemas` 重建缓存，否则新列查询会静默返回 NULL。

### 2.4 代码质量检查 (Lint & Format)

本项目使用 `ruff` 统一管理 lint 与代码格式（配置见 `pyproject.toml` 的 `[tool.ruff]`）。检查范围为核心代码（`storage/`、`backtest/`、`data_ingestion/`、`utils/`、`config/`、`analysis/`、`tools/`、`main.py`、`tests/`），`workspace/` 下的开发脚本被排除。

```bash
uv run ruff check .        # 静态检查（规则: E/F/I/UP）
uv run ruff format .       # 自动格式化
uv run ruff format --check .   # 检查格式是否符合规范（CI 用）
```

> **E501 行长度说明**：`E501` 已配置忽略。结构性超长行由 `ruff format` 自动换行；剩余的 SQL/HTML/中文标签等字符串字面量不做强制拆行。

### 3.3 日频回测 (`run-backtest`)

`run-backtest` 读取 TOML 配置并执行已注册策略。当前内置 `quality-value-recovery`（低估值、质量与趋势）、`price-momentum`（中期动量与趋势）、`multi-factor-quality-value-momentum`（七因子合成）和 `factor-composite-experiment`（单因子/小组合实验）四种策略。所有策略均可通过 `[run].rebalance_frequency` 选择 `monthly`（默认）、`weekly`、`biweekly` 或 `every_n_trading_days`；每 N 日模式还必须设置正整数 `rebalance_interval_trading_days`。信号在配置化调仓日收盘后产生，并在下一交易日开盘成交；估值使用不复权价格，收益使用后复权价格。

正式多因子策略的 `[strategy.parameters].portfolio_weighting` 可设为 `equal`（默认等权）、`rank_decay`（按综合排名线性递减）或 `inverse_volatility`（按60日历史波动率倒数）。三种方式均固定相同前 `holding_count` 只股票，只改变这些股票的权重；波动率倒数法遇到无效波动率会拒绝运行。`config/backtest/multi_factor_quality_value_momentum_portfolio_weighting_production.toml` 提供三种仓位法的同池 Walk-forward/生产训练对照，固定50只股票、缩尾0.05~0.95和Ridge 0.1，验证集负责选择仓位法。

若要分别研究月频和双周频下的持仓数、Ridge 与仓位法，可使用 `multi_factor_quality_value_momentum_monthly_expanded_grid_evaluation.toml` 与 `multi_factor_quality_value_momentum_biweekly_expanded_grid_evaluation.toml`。两者各比较持仓数 20/30/40/50、Ridge 0.1/1.0 和三种仓位法，共 24 个候选；月频使用 20 日标签，双周频使用 10 日标签。两份研究各自只以验证集选参，频率间的测试结果只能并列描述，不能据此自动替换生产频率。

`multi_factor_quality_value_momentum_biweekly_inverse_volatility_production.toml` 是已人工确认的双周逆波动生产训练配置：它固定逆波动仓位法，只在持仓数 20/30/40/50 与 Ridge 0.1/1.0 的 8 个候选中使用 Walk-forward 验证指标锁参，然后按最新完整标签窗口重新拟合因子权重并输出首次上线目标；测试收益不参与锁参。

```bash
uv run main.py list-backtest-strategies

uv run main.py run-backtest \
  --backtest-config config/backtest/quality_value_recovery.toml

uv run main.py run-backtest \
  --backtest-config config/backtest/multi_factor_quality_value_momentum.toml

uv run main.py run-backtest \
  --backtest-config config/backtest/factor_experiment_reversal.toml
```

示例 TOML 位于 `config/backtest/`。将 `[run]` 中的 `benchmark_symbol` 设为空字符串可跳过 ETF 基准。每次运行会在 `workspace/backtest/results/` 创建独立目录，保存解析后的参数 JSON、每日净值、调仓目标、成交记录和摘要；该目录是实验产物，不纳入版本控制。因子接口与计算口径见 [独立因子库](factor_library.md)，完整的策略参数、数据口径与扩展边界见 [日频股票回测](backtest.md)。

### 3.3.1 因子诊断 (`diagnose-factors`)

因子诊断在信号日收盘后生成特征，使用下一交易日开盘作为统一入场点，并计算 1、5、20 个交易日持有期的后续收益。低值更优的因子会依据注册元数据自动调整 Rank IC 和分位数组合方向。

```bash
uv run main.py diagnose-factors \
  --factor-names price_momentum_120d valuation_pe_ttm quality_roe_weighted \
  --start-date 2018-01-01 \
  --end-date 2025-12-31 \
  --horizons 1 5 20 \
  --quantile-count 5 \
  --output workspace/factor_diagnostics/quality_value_momentum
```

输出目录包含 `summary.md`、`summary.csv`、`coverage.csv`、`daily_rank_ic.csv`、`quantile_returns.csv`、`turnover.csv`、`signal_autocorrelation.csv`、`factor_correlation.csv` 和 `parameters.json`。因子诊断不会修改数据湖，也不会运行或改变回测策略。

### 3.3.2 因子实验评估 (`evaluate-factor-experiments`)

研究配置必须显式列出候选回测 TOML，并定义固定的训练、验证、测试日期。启用 `[training]` 后，系统使用候选配置调仓日的点时因子，把未来收益按信号日转为截面百分位排名并去均值，使每个信号日总权重相同，再拟合向候选先验收缩的非负、和为 1 的因子权重。正式策略训练完整覆盖七个因子，显式零权重不会恢复为默认权重；有限网格的每组组合独立训练。不同频率和 N 值使用独立缓存键；每 N 日模式在各训练、验证、测试切分的起始日重新计数。设置 `refit_selected_on_train_validation=true` 时，验证选参后会在训练集和验证集合并区间重新拟合入选权重，再冻结进入测试。验证分数、权重结构、样本覆盖或重拟合不合格时方案会被拒绝，测试段不被读取。训练缓存只在当前窗口内有效并有明确上限。

```bash
uv run main.py evaluate-factor-experiments \
  --research-config config/backtest/factor_experiment_evaluation.toml
```

正式样本外研究推荐使用 `config/backtest/factor_experiment_evaluation_robust.toml`。它采用 3 年训练、2 年验证、2 年测试的完整自然年 Walk-forward，验证和测试各要求至少 20 个可执行信号日，并移除基线中已确认没有区分度的 `ridge_alpha=1.0`。原配置保留为短窗口基线，不应与稳健配置的测试结果混合。

结果写入 `workspace/backtest/evaluations/`。除原有 `parameters.json`、`summary.md`、训练、指标、选择和权重诊断文件外，`research_validity.csv` 保存逐组合的样本、模型结构和验证分数门禁，`research_protocol.csv` 保存训练失败比例、选择负担、Walk-forward 测试窗口独立性和完成窗口数门禁。固定切分是独立的描述性基线；它不计入 Walk-forward 测试汇总、该汇总的完成窗口数或生产参数选择，因此允许与 Walk-forward 测试期重叠，但两类测试结果不得合并为独立样本外证据。报告单独展示执行状态、`protocol_status` 和 `strategy_evidence_status`；协议通过不代表策略收益有效。`retrospective_method_development=true` 表示相关历史测试期已经被查看，此时策略证据固定标记为 `retrospective_descriptive_only`。数据快照当前为弱溯源：报告必须显示 `best_effort`、`content_addressed=false` 和限制原因，并确认运行首尾可观察快照一致。测试集不用于调参；需要查看入选方案的完整目标、交易和每日净值时，再对对应候选单独运行 `run-backtest`。

完整参数搜索会在每个 split 内以最多 2 组因子输入和 1 个市场区间的有界 LRU 缓存，复用因子实验的原始点时输入、基础候选表以及行情索引结构，减少重复查询、因子计算和行情准备；训练缓存由 `[training].max_training_cache_entries` 单独限制，缓存不跨 split，且每组参数仍重新计算缩尾、排名、组合权重和持仓状态。

研究评估报告的 `parameters.json` 和 `summary.md` 还记录评估进程峰值 RSS、2 GiB 进程资源预算、单次数据加载目标以及训练和回测缓存上限；若全量评估实际超过预算，报告会明确标记而不会伪装成通过。

### 3.3.3 因子生产模型训练 (`train-factor-production-model`)

该命令先运行历史研究协议，只用 Walk-forward 验证指标聚合锁定因子外层参数，测试收益不参与排序；随后从最新行情日向前扣除标签期限，把尚无完整未来收益的交易日排除，并使用最近 6 年数据重新拟合最新因子权重。

```bash
uv run main.py train-factor-production-model \
  --research-config config/backtest/multi_factor_quality_value_momentum_production.toml \
  --as-of-date 2026-08-23
```

结果默认写入 `workspace/backtest/production_models/`。`production_targets.csv` 是首次从空仓上线的初始化目标，信号由最新完整收盘数据形成，最早下一交易日执行；它不是成交记录。若账户已经运行，非调仓日应维持原策略持仓，必须结合真实持仓才能计算差额订单。命令不连接券商、不自动下单。

目标数量必须等于锁定的 `holding_count`。若当天行情或点时因子尚未完整同步，导致有效股票不足，生产训练会拒绝输出集中化目标；请使用最近完整市场日，或待同步和质量核验完成后重试。

### 3.3.4 因子实验暴露诊断 (`diagnose-factor-exposures`)

该命令对 `factor-composite-experiment` 的每个信号日可选股票池和最终入选持仓做点时规模分组比较。市值来自 `v_daily_valuation.market_cap`，规模分组在每个信号日独立计算，规模组 1 为较小市值组，最后一组为较大市值组。

```bash
uv run main.py diagnose-factor-exposures \
  --backtest-config config/backtest/factor_experiment_value_growth.toml \
  --quantile-count 5
```

结果写入 `workspace/factor_exposure_diagnostics/`，包含 `summary.md`、`size_exposure.csv`、`size_exposure_summary.csv`、`size_exposure_coverage.csv` 和 `parameters.json`。每个信号日必须至少有 `quantile_count` 个有效市值候选，否则命令会拒绝生成不完整报告。报告给出可选池与入选持仓的规模占比、选择提升和市值覆盖率；它不改变回测行为，也不构成收益因果归因。当前 `stocks.industry` 没有历史生效日期和版本，不能用于历史行业暴露或行业中性结论，报告会明确记录这一限制。

### 3.3.5 因子实验中性化对照 (`diagnose-factor-neutralization`)

该命令在同一候选池、同一综合评分和同一持仓数量下，对照基准选股与三种逐信号日截面残差化选股：`industry`、`size` 和 `industry_size`。行业控制变量来自 `industry_classification_sw` 的 `effective_date` ASOF 结果，规模控制变量是点时 `market_cap` 的 `log` 值。缺失控制变量的候选会被排除并记录覆盖率；有效候选不足持仓数的信号日标记失败，不回退到基准目标。

```bash
uv run main.py diagnose-factor-neutralization \
  --backtest-config config/backtest/factor_experiment_value_growth.toml \
  --quantile-count 5
```

结果默认写入 `workspace/factor_neutralization_diagnostics/<name>_<timestamp>/`，包括模式汇总、控制变量覆盖率、与基准目标重合率、逐行业暴露明细和逐规模组暴露明细。行业暴露以全候选池中的已分类股票为 universe 分母，规模暴露以全候选池中的正且有限市值候选为 universe 分母，selected 分母只使用相应有效目标；被排除候选仍记录在覆盖率文件。残差化只改变评分排序，不保证最终组合严格满足行业或规模配额；目标重合率下降、暴露下降也不等于样本外收益提升。因此该命令是研究对照，不接入正式策略，不改变训练权重、交易和净值。

### 3.3.6 因子实验比例配额选股对照 (`diagnose-factor-constrained-selection`)

该命令固定原始综合评分，在有效行业、规模或行业×规模候选池内按候选数量比例分配持仓配额。三种模式分别为 `industry_quota`、`size_quota` 和 `industry_size_quota`；配额使用 Hamilton 最大余数法，组内再按原始 `score` 降序和股票代码升序选股。缺失控制变量的候选不参与对应模式配额，覆盖率和失败信号日单独记录，不回退到基准目标。

```bash
uv run main.py diagnose-factor-constrained-selection \
  --backtest-config config/backtest/factor_experiment_value_growth.toml \
  --quantile-count 5
```

结果默认写入 `workspace/factor_constrained_selection_diagnostics/<name>_<timestamp>/`，包含 `summary.md`、`parameters.json`、`constraint_summary.csv`、`constraint_coverage.csv`、`constraint_target_overlap.csv` 和 `constraint_exposure.csv`。配额误差是实际入选数减目标配额，联合行业×规模配额可能显著改变原始目标；该命令只用于风险暴露和可执行性对照，不改变正式策略、训练权重、交易或净值。

### 3.3.7 因子选股变体统一成本与成交回测 (`evaluate-factor-selection-variants`)

该命令把 `baseline`、`neutralized_industry`、`neutralized_size`、`neutralized_industry_size`、`industry_quota`、`size_quota` 和 `industry_size_quota` 七种目标送入同一个日频回测引擎。所有变体共享候选评分、行情结构、T+1 开盘成交、后复权净值、基准、手续费和滑点；换手只统计 BUY/SELL，DELIST 和 SKIP_REBALANCE 单独统计。

```bash
uv run main.py evaluate-factor-selection-variants \
  --backtest-config config/backtest/factor_experiment_value_growth.toml \
  --evaluation-start-date 2022-07-01 \
  --evaluation-end-date 2024-06-30 \
  --quantile-count 5
```

评估日期必须成对指定。显式日期用于锁定测试区间时，报告才标记为锁定评估；不指定则使用 TOML 原始区间并明确写为非样本外比较。结果写入 `workspace/factor_selection_comparison/`，包括标准摘要、解析参数、各变体收益/风险/换手/成本、逐日净值、逐笔成交、目标、覆盖失败和与 baseline 的目标重合。控制变量不完整或有效目标不足时不回退到基准，报告必须结合覆盖率和失败原因解释。

### 3.3.8 多因子组合边际贡献验证 (`evaluate-factor-marginal-contributions`)

该命令只接受正式 `multi-factor-quality-value-momentum` 策略，在所有七个因子同时有效的公共候选池上构造 15 个变体：完整组合、七个单因子和七个 leave-one-out 组合。完整组合沿用配置权重，单因子权重为 1，leave-one-out 按剩余配置权重归一化。所有变体共享同一行情准备对象和日频回测引擎，报告同时记录覆盖、目标重合、收益、风险、换手和交易成本。

```bash
uv run main.py evaluate-factor-marginal-contributions \
  --backtest-config config/backtest/multi_factor_quality_value_momentum.toml \
  --evaluation-start-date 2022-07-01 \
  --evaluation-end-date 2024-06-30
```

结果写入 `workspace/factor_marginal_contribution/`。该验证用于判断因子是否提供独立信息或与其他因子形成互补，不会自动修改正式策略；若基准行情不可用，报告会保留缺失状态并告警。

### 3.3.9 交易容量与流动性诊断 (`diagnose-factor-liquidity-capacity`)

该命令固定正式 `multi-factor-quality-value-momentum` 的因子、目标和回测成交路径，读取 `daily_kline.amount` 与 `BacktestDataAccess` 构造的点时 `market_cap`。滚动平均成交额只包含信号日及更早的交易日，订单参与率使用信号日快照与回测订单名义金额计算；执行日的成交额不用于容量估算。诊断只保留候选信号日快照和回测所需的五列行情；行情读取使用轻量日历和重复键按需去重，统一视图只读取原子晋级后的 `data.parquet`，查询结果在进入 Pandas 后脱离 DuckDB 缓冲区并在信号物化后释放 DuckDB 缓存，避免多份宽表、同步临时文件和逐行嵌套字典造成不必要的峰值内存。

```bash
uv run main.py diagnose-factor-liquidity-capacity \
  --backtest-config config/backtest/multi_factor_quality_value_momentum.toml \
  --evaluation-start-date 2022-07-01 \
  --evaluation-end-date 2024-06-30
```

结果写入 `workspace/factor_liquidity_capacity/`，包含 `liquidity_signal_summary.csv`、`liquidity_buckets.csv`、`liquidity_trades.csv`、`liquidity_capacity_summary.csv`、`liquidity_targets.csv`、正式策略基线和 `summary.md`。默认滚动窗口为 20 个交易日，实际窗口会写入 `parameters.json`；默认参与率上限为 5%、10%、20%，可以用 `--participation-limits` 传入其他 `(0, 1]` 小数。该容量是单笔订单参与率近似，不是市场冲击、盘口深度或成交概率模型；缺失流动性、无效名义金额、跳过调仓和退市清算单独审计，诊断不会删除目标或修改正式策略。

### 3.4 定时调度 (每周六凌晨 03:00 sync-all)

> **当前状态：已停用（2026-11-06）。** 已对 `com.quantpylab.sync-all` 执行 `launchctl bootout` 并在 launchd 中标记为 disabled，不再每周六 03:00 自动触发。需要恢复时，先运行 `launchctl enable gui/$(id -u)/com.quantpylab.sync-all`，再执行下文「安装」命令。

基于 **launchd LaunchAgent** 实现每周六自动同步（`StartCalendarInterval` 的 `Weekday=6`，launchd 星期约定 0=周日、1..6=周一..周六），入口脚本为 `tools/schedule_sync_all.py`，调度配置模板为 `config/launchd/com.quantpylab.sync-all.plist`（含机器绝对路径，换机/重建 venv 需同步修改）。若周六凌晨机器睡眠，launchd 会在唤醒后补跑错过的触发；若周六处于关机/断电状态，launchd 不承诺补触发，本周留空，数据由下周六的增量同步自动覆盖整周缺失区间。

**触发与判定逻辑**（每周六 03:00 触发一次 wrapper）：
1. 项目根目录不存在（外置卷未挂载）→ 记日志并以失败退出
2. 安装新浪源请求保护层（幂等，覆盖交易日历请求）
3. 数据日 = 最近一个交易日（周六凌晨即上周五；若周五为节假日休市，则取节前最后一个交易日）；交易日历不可用 → 判定失败（退出码 1）
4. 已记录 sync-all 成功（`last_sync_date >= 数据日`）→ 退出（零同步请求；同日重复触发或失败后手动补跑同样跳过）
5. 执行 sync-all 流水线；整体重试次数由 `SYNC_ALL_MAX_RETRIES` 控制，当前配置为 `0`，因此每次调度只执行一次
6. 全部成功 → 记录状态 `sync_status` 表 (`dataset='sync_all', symbol='ALL'`, **日期=数据日**)，每周末一次补齐该周全部缺失交易日（各环节按各自库内最新日期增量抓取，一次运行覆盖整个缺失区间，无穿越）；SQLite 状态读写由独立的 `SYNC_STATUS_MAX_RETRIES` 控制，当前配置为 `3`；流水线失败/中止 → 不记录，下周六自动补跑（期间任意时刻手动执行 `tools/schedule_sync_all.py` 亦可补跑）

**成功判定（三态）**：`sync_all_data_flow` 汇总 8 个环节（stocks/metadata/indicators/financial/ttm/share/holder/kline）的失败计数：
- `success`：全部环节失败数为 0
- `retryable`：任一环节存在失败；仅当 `SYNC_ALL_MAX_RETRIES > 0` 时按配置次数与 `SYNC_ALL_RETRY_INTERVAL_SECONDS` 间隔整体重试，当前配置为 `0`，失败留待下次调度或人工重跑
- `blocked`：新浪 IP 风控（含 kline/share 环节传播）→ 不重试（等待解封），下周六补跑

**CLI 退出码**：手动执行 `uv run main.py sync-all` 时，`blocked` 和 `retryable` 状态均退出码为 1；全部成功才退出码为 0。`retryable` 可重跑，增量逻辑会自动补缺。

**耗时**：每周六一次全市场同步的总耗时构成：`holder` 环节约 +2~2.5 小时（逐股串行；巨潮季度快照同批次内共享缓存，缺数股首轮回填约 +1~2 分钟）。顺序上 holder 置于 kline 之前：行情遇新浪风控中止时户数已落袋；反之 holder 失败也会使整单判 `retryable`（下周六补跑只补失败部分）。由于 sync-all 同时承载财报披露日历驱动的增量同步，周调度意味着财报数据最晚到周六才入库，需要更及时的数据时应手动执行 `uv run main.py sync-all`。

**安装**：
```bash
cp config/launchd/com.quantpylab.sync-all.plist ~/Library/LaunchAgents/
launchctl load ~/Library/LaunchAgents/com.quantpylab.sync-all.plist
```

**卸载**：
```bash
launchctl unload ~/Library/LaunchAgents/com.quantpylab.sync-all.plist
rm ~/Library/LaunchAgents/com.quantpylab.sync-all.plist
```

**查看运行状态与日志**：
```bash
launchctl list | grep quantpylab
tail -f logs/error.log                   # 错误日志
tail -f logs/app.log                     # 流水线日志
sqlite3 data/metadata.db "SELECT * FROM sync_status WHERE dataset='sync_all'"
```

**手动补跑**（已同步过最近交易日时零请求退出；未同步时会真实执行数小时流水线）：
```bash
uv run python tools/schedule_sync_all.py
```
（周六 03:00 触发失败、机器错过触发，或需要提前获取本周数据时使用，数据日仍取最近交易日。`tools/` 为项目核心脚本目录，此写法与 `uv run main.py` 同类，不违反"禁止命令行 uv run 包裹临时代码"规范；或直接执行 `/Volumes/wdblack/some_project/QuantPyLab/.venv/bin/python tools/schedule_sync_all.py`，与 launchd 调用方式一致。）

> **注意**：launchd 的 stdout/stderr 管道为始终存在的 `/dev/null`；本地 `/bin/sh` 只负责确认项目外置卷和 `logs/` 可用，再以绝对路径启动 Python。卷未挂载时记录到 `~/Library/Logs/QuantPyLab/launcher.log` 并失败退出；正常运行的流水线日志由项目日志器写入 `logs/app.log` / `logs/error.log`。

---

## 4. 数据查询指南 (Data Query Guide)

本项目的所有数据均通过 **DuckDB 逻辑视图 (Unified View)** 暴露。你可以通过以下两种标准路径进行查询：

### 4.1 路径 A：交互式 CLI 查询 (零代码)
适用于快速验证单只股票的状态或结构，推荐直接使用 `duckdb` 命令行工具。

**示例：查询某股票的 TTM 财务指标**
```bash
# 直接在命令行执行（需系统安装 duckdb）
duckdb -c "
INSTALL icu; LOAD icu;
SELECT report_date, revenue_ttm/1e8 as rev_100m, net_profit_ttm/1e8 as np_100m 
FROM read_parquet('data/warehouse/financial/ttm/symbol=002487/data.parquet')
ORDER BY report_date DESC LIMIT 5;"
```

**示例：查询估值视图 (需加载视图定义)**
```bash
# 先导出视图定义，然后交互查询
uv run main.py export-views -o /tmp/views.sql
duckdb -init /tmp/views.sql -c "SELECT * FROM v_daily_valuation WHERE symbol='600519' LIMIT 5"
```

### 4.2 路径 B：编程式查询模板 (推荐用于分析)
在编写 `workspace/research/` 下的分析脚本时，**必须使用 `db_manager`**，并在查询前通过 `ensure_views(...)` 显式声明所需视图（DAG 依赖自动带出）。研究产生的结论性文档应存放在 `investigation/` 对应子目录下。

**最小查询模板 (`investigate_data.py`)：**
```python
from storage.database.manager import db_manager
import pandas as pd


def main():
    # 1. 获取连接 (视图默认不加载，需显式声明)
    conn = db_manager.get_duckdb_conn()
    db_manager.ensure_views("v_daily_valuation")  # 依赖视图 (daily_kline 等) 自动注册
    symbol = "002487"

    # 2. 编写 SQL (推荐使用 TTM 或 估值视图)
    query = f"""
    SELECT date, market_cap/1e8 as mkt_cap, pe_ttm, pb 
    FROM v_daily_valuation 
    WHERE symbol = '{symbol}' 
    ORDER BY date DESC LIMIT 20
    """

    # 3. 转换为 DataFrame 并分析
    df = conn.execute(query).df()
    print(df)


if __name__ == "__main__":
    try:
        main()
    finally:
        db_manager.close_all()  # 务必关闭连接释放资源
```

### 4.3 路径 C：外部工具 (DBeaver)
1. 运行 `uv run main.py export-views` 生成 SQL 定义。
2. 在 DBeaver 中新建 DuckDB 连接。
3. 执行导出的 SQL 脚本即可直接在可视化界面查询逻辑视图。

### 4.4 视图加载机制：按需注册 + schema 预声明
视图系统采用两层机制，保证内存占用可控（初始化峰值 < 0.2GB，单次数据加载目标 < 1.5GB；完整研究评估进程预算为 2GB）：

1. **按需注册 (Lazy Loading)**：`get_duckdb_conn()` 不自动注册任何视图；通过 `db_manager.ensure_views('view_name', ...)` 声明所需视图，系统按 DAG 拓扑序注册（含全部依赖），已注册视图自动跳过。
2. **schema 预声明 (Schema Predeclaration)**：视图 SQL 通过 `read_parquet(..., schema=MAP(...))` 预声明列集与类型，替代 `union_by_name=1` 的运行时全分片 schema 推断（后者需扫描全部 5500+ 分片 footer，导致 6-7GB 峰值内存）。schema 缓存位于 `storage/database/views/schemas/<dataset>.json`，由 `rebuild-schemas` 命令生成。
   - `symbol` 分区列通过 `filename=true` + `regexp_extract(filename, 'symbol=(\d+)', 1)` 从路径提取。
   - **schema 外列查询静默返回 NULL 而非报错**：字段变更后必须执行 `uv run main.py rebuild-schemas`，否则新列数据不可见。

---

## 5. 常见陷阱 (Pitfalls)

编写分析脚本时，注意避开以下已知的易错点：

### 5.1 `adj_factor` 不在 `v_daily_valuation` 中
`v_daily_valuation` 内部使用了 `adj_factor` 计算 `close_hfq`，但**视图不暴露原始 `adj_factor` 字段**。
```python
# ❌ 错误：v_daily_valuation 没有 adj_factor 列
SELECT date, raw_close, adj_factor FROM v_daily_valuation WHERE ...

# ✅ 正确：需要复权因子时直接查基表 daily_kline
SELECT date, close, adj_factor, close * adj_factor as close_hfq
FROM daily_kline WHERE symbol = '002594'

# ✅ 正确：只需要后复权价时直接用 v_daily_valuation 的 close_hfq
SELECT date, raw_close, close_hfq FROM v_daily_valuation WHERE ...
```

### 5.2 股价类型必须显式标注
`v_daily_valuation` 包含两种收盘价，字段名已明确区分，**禁止混用**：
- `raw_close`：**不复权市价**（用于目标价定价、盈亏比计算、市值计算）
- `close_hfq`：**后复权价**（用于长周期趋势分析、均线系统、支撑阻力位判定）

```python
# ❌ 错误：把 raw_close 用于 MA 趋势分析（受分红除权干扰）
SELECT AVG(raw_close) FROM ...

# ✅ 正确：用后复权价做技术分析
df['ma60'] = df['close_hfq'].rolling(60).mean()
```

### 5.3 财务表列名为中文，SQL 中需正确转义
三大报表 (`fin_balance_sheet`, `fin_income_statement`, `fin_cashflow_statement`) 和指标表 (`fin_indicator`) 的列名为中文，在 Python 字符串中需要双引号包裹：
```python
# ✅ 正确：双引号（SQL 标识符）包裹中文列名
query = """
    SELECT report_date, "营业收入"/1e8 as rev_100m, "归属于母公司所有者的净利润"/1e8 as np_100m
    FROM fin_income_statement WHERE symbol='002594'
"""
```

### 5.4 `report_date` 类型为 VARCHAR 非 DATE
财务报表的 `report_date` 存储为 `VARCHAR`（如 `'20251231'`），不能用 `>=` 直接与 Python 的 `datetime.date` 比较：
```python
# ✅ 正确：字符串比较
WHERE report_date >= '20200101'

# ❌ 错误：date 类型与 varchar 混用
WHERE report_date >= '2020-01-01'  # 格式不匹配
```

### 5.5 Parquet 分区路径格式
若需直接读 Parquet（而非通过视图），Hive 分区的路径格式必须精确匹配，不可猜测：
```
# 正确路径格式（参考 docs/view_definition.sql）
data/warehouse/daily_kline/*/data.parquet
data/warehouse/financial/ttm/*/data.parquet
data/warehouse/financial_statements/type=balance/*/data.parquet
data/warehouse/indicators/*/data.parquet
data/warehouse/share_capital/*/data.parquet
```

### 5.6 `report_date` 格式在 TTM 表中为 `YYYYMMDD`
`fin_ttm.report_date` 和 `pub_date` 均为 `YYYYMMDD` 格式的字符串（如 `'20260331'`），在用 `ORDER BY report_date` 之前无需转换，字符串排序即等于日期排序。但在需要与 `v_daily_valuation.date`（DATE 类型）进行 JOIN 时，需使用 `strptime(pub_date, '%Y%m%d')::DATE` 进行类型转换。

### 5.7 务必 `close_all()` 释放资源
使用 `db_manager` 的脚本必须在最后调用 `close_all()`：
```python
if __name__ == "__main__":
    try:
        main()
    finally:
        db_manager.close_all()  # 必备，防止资源泄漏
```

### 5.8 `uv run python script.py` 需加 `PYTHONPATH=.`

Python 运行脚本文件时会将**脚本所在目录**（而非当前工作目录）加入 `sys.path[0]`。因此从 `workspace/research/` 下的脚本 `import storage.database.manager` 会失败：

```bash
# ❌ 错误：ModuleNotFoundError: No module named 'storage'
cd /path/to/project
uv run python workspace/research/某公司/scripts/query.py

# ✅ 正确：显式指定 PYTHONPATH 为项目根目录
cd /path/to/project
PYTHONPATH=. uv run python workspace/research/某公司/scripts/query.py
```

> **原因**：`uv run` 保持了 Python 的标准行为——执行文件时 `sys.path[0]` 指向文件所在目录。只有执行 `-c` 内联代码或 `-m` 模块时，`sys.path[0]` 才为当前工作目录。因此 `uv run python -c "from storage.database.manager import db_manager"` 能正常工作，但 `uv run python path/to/script.py` 不能。

### 5.9 必须用 `uv run python`，不能用系统 `python3`

项目的所有依赖（`duckdb`、`pandas` 等）安装在 `.venv` 中，系统 `python3` 无法访问：

```bash
# ❌ 错误：ModuleNotFoundError: No module named 'duckdb'
python3 -c "from storage.database.manager import db_manager"

# ✅ 正确：通过 uv 运行以激活虚拟环境
uv run python -c "from storage.database.manager import db_manager"
```

### 5.10 `v_daily_valuation` 不含 OHLCV 行情字段

`v_daily_valuation` 是估值分析视图，仅暴露计算估值所需的字段（`raw_close`、`close_hfq`、`total_shares`、`market_cap`、`pe_ttm`、`pb`、`ps_ttm`、`pcf_ttm`）。**不含 `open`、`high`、`low`、`volume`、`amount`**。

做技术面分析（成交量、波动率、均线系统等）时需要 JOIN `daily_kline`：

```python
# ❌ 错误：v_daily_valuation 没有 open/volume 列
SELECT date, open, high, low, close, volume
FROM v_daily_valuation WHERE symbol = '002028'

# ✅ 正确：JOIN daily_kline 获取完整行情
SELECT k.date, k.open, k.high, k.low, k.close, k.volume, k.amount,
       v.close_hfq, v.pe_ttm
FROM daily_kline k
JOIN v_daily_valuation v ON k.symbol = v.symbol AND k.date = v.date
WHERE k.symbol = '002028'
```

> **注意**：`daily_kline` 只有不复权价格（`open/high/low/close`）和 `adj_factor`，需要后复权价格时通过 `v_daily_valuation.close_hfq` 或自行计算 `close * adj_factor` 获取。

---

## 6. 环境维护
- **上下文刷新**: 在 Gemini CLI 中执行 `/memory refresh`。
- **命名准则**: 本项目严禁使用模糊命名，所有新增指令必须符合 `动作-对象` 规范。
