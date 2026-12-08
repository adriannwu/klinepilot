# KLinePilot — Double 7 A3（VOO ↔ XLK/QQQM/SMH 三选一）技术开发方案

- **版本**：v1.1（2026-12-02 修订）
- **日期**：2026-12-02
- **适用项目**：KLinePilot（`us_stock_review` 独立 OrbStack 容器服务，端口 `8899`，SQLite 数据库 `data/market_review.db`）
- **实施口径**：A3 作为**独立模拟账户与独立页面**运行（新增 `data/a3_review.db` 与「Double 7 A3」页签），**不改动**现有「Double 7 · VOO / XLK」账户的账本、分红、通知与历史记录。A3 首次启用时从 **2026-11-30 收盘信号**开始回放，首个模拟成交在 **2026-12-01 开盘**，与现有 Double 7 并行；若首次部署时已错过该日，会自动补齐（无成交时安全重建，已有成交则保留）。页面同时提供独立的**手动交易录入与编辑/删除**，与 A3 系统账户分表管理。文中的主账户迁移方案保留，供未来决定合并时参考。

## 一、升级背景与目标

当前 KLinePilot 的 Double 7 模拟账户（`double7.py`）运行的是「`VOO` 底仓 ↔ `XLK` 原版 Double 7」双标的切换方案。基于近 10 年（`2016-12 ~ 2026-12`，2,513 个交易日，Alpaca SIP 含股息复权）单变量消融回测（详见同目录 `double7_10y_comparison.md`），将切换目标扩展为「`XLK / QQQM / SMH` 三选一（方案 A3；研究以 QQQ 代理纳指 100）」后：
- 10 年总收益由 `+388.9%` 提升至 **`+563.5%`**（年化 CAGR `17.20% → 20.84%`）；
- 夏普比率由 `0.86` 提升至 **`0.96`**（全组最高），Calmar 比率由 `0.53` 提升至 **`0.63`**；
- 最大回撤由 `-32.5%` **略升至 `-32.9%`（+0.4 个百分点，并非持平）**，完整 D7 交易次数由 108 笔增至 130 笔；
- 在保留纯科技/半导体高弹性的同时，避免单押单一半导体 ETF（`SMH`）的行业集中风险。

**口径说明**：上述提升是 SPY 底仓研究账户的结果；线上现有 Double 7 使用 VOO 底仓，仓库十年表口径为 `+367.77%`。两者不可直接横比，A3 上线后的业绩应与同期 VOO 底仓基线重新比较。A3 相对「只持有 QQQ」的增量主要来自择时与半导体配置，研究文档应把 QQQ 买入持有也列为基准。

**QQQM 替换说明**：研究和 10 年对比使用 QQQ 作为纳指 100 代理，因为 QQQM 于 2020-10 才成立、没有完整十年数据。实盘与模拟账户使用 QQQM（与 QQQ 跟踪同一指数，费率 0.15% vs 0.20%），历史结论可近似平移；两者价格水平与流动性不同，估值和滑点按各自实际行情处理。旧 QQQ 记录仍保留兼容显示；若升级时 A3 仍持有 QQQ，下一次收盘检查会按 A3 规则卖出 QQQ 并回到 VOO 或新目标。

**本次开发目标**：在不破坏现有 `VOO/SPY/XLK` 历史模拟账本、分红记录、拆股记录与 iMessage 推送机制的前提下，新增独立的 **Double 7 A3（`VOO ↔ XLK/QQQM/SMH` 三选一）** 模拟账户与看板页面，并同步更新自动化单元测试。

## 二、交易规则与状态机精确定义

### 2.1 标的集合与角色

- **基础底仓（`BASE`）**：`VOO`（历史记录兼容 `SPY`）
- **进攻目标池（`TARGETS`）**：`XLK`（科技行业 ETF）、`QQQM`（纳指 100 ETF，费率低于 QQQ）、`SMH`（半导体 ETF）
- **单一满仓原则**：同一时刻仅持有 1 只标的（`VOO` 或三只进攻标的之一），不拆分槽位，不引入止损或分批加仓（10 年回测已证伪止损与 40/60 分批）。

### 2.2 指标计算口径（零未来函数）

对目标池每只标的（`XLK`、`QQQM`、`SMH`），在每个美东交易日收盘后（`16:00 ET + CLOSE_DELAY`），仅使用当日及之前连续 200 个交易日的有效收盘价计算：
- `SMA200`：最近 200 个交易日收盘价算术均值；
- `LOW7`：最近 7 个交易日（含当日）收盘价最小值；
- `HIGH7`：最近 7 个交易日（含当日）收盘价最大值；
- `RSI(2)`：Wilder 平滑 2 周期相对强弱指标（自 200 日窗口起始的两组涨跌均值递推，保证同一窗口内的确定性）。

### 2.3 状态转移与同日多触发排序（Tie-Break）

| 当前持仓（`held`） | 触发条件（收盘确认） | 下一交易日开盘目标（`target`） | 说明与边界规则 |
| :--- | :--- | :--- | :--- |
| `CASH` | 首次运行初始化 | `VOO` | 与现有 Double 7 一致：首个收盘检查生成建仓计划，次日开盘建立 VOO 底仓；不在此日直接跳入进攻标的，保证与历史回放的起点一致。 |
| `VOO` / `SPY` | 至少 1 只目标满足 `Close > SMA200` 且 `Close == LOW7` | 命中标的中 `RSI(2)` 最低者；`RSI(2)` 相同时按固定优先级 **`SMH` → `XLK` → `QQQM`** 选择 | 若多只标的同日触发，按 `(RSI2 升序, 优先级 SMH=0、XLK=1、QQQM=2)` 确定性选出唯一标的 |
| `VOO` / `SPY` | 三只目标均未触发 | `VOO` | 继续持有底仓（若当前为历史 `SPY` 则按既有规则切至 `VOO`） |
| `XLK` / `QQQM` / `SMH` | 当前持仓标的 `Close == HIGH7` | `VOO` | 达到 7 日收盘新高，次日开盘全仓卖回 `VOO` |
| `XLK` / `QQQM` / `SMH` | 当前持仓标的 `Close < HIGH7` | 保持当前持仓 | 持仓期间锁定，即使另外两只目标出现 7 日低点也不中途换仓，避免无谓双边滑点 |

## 三、独立账本与数据库设计

本次实施为独立 A3 模拟账户，使用独立 SQLite 文件 **`data/a3_review.db`**，与现有 `market_review.db` 中的 Double 7 账本完全隔离。A3 库复用 `double7.initialize()` / `double7_account.initialize()` 的建表逻辑（表名相同、文件不同），并做以下扩展；现有账户的历史成交、分红、拆股与通知不会被改写。

### 3.1 表结构与运行日志

- 复用：`double7_checks`、`double7_switches`、`double7_notices`、`double7_orders`、`double7_marks`、`double7_splits`、`double7_split_sync`、`double7_plan_revisions`、`double7_dividends`、`double7_budget_revisions`、`double7_model_change`。
- 新增（两个库都会创建，主账户不写入）：`double7_symbol_marks(day TEXT, symbol TEXT, close REAL, PRIMARY KEY(day, symbol))`，统一记录 `VOO/SPY/XLK/QQQM/SMH` 每日收盘价（QQQ 仅作历史兼容）。
- A3 库内创建 `job_runs_log`（与主库同构），`job_type='a3'`，用于重试判断与页面显示；主库仍记录一份供「通知配置与运行日志」查看。
- A3 库内另有 `a3_meta(name,value)` 记录 `bootstrap_day`（值为 `START_DAY:RULESET`，规则版本变化时自动从 `START_DAY` 重建系统账本，手动交易账本保留；重建前已推送的通知不会重发），以及独立的 `double7_manual_holdings` / `double7_manual_trades`（A3 手动交易账本，允许 `VOO/XLK/QQQM/SMH`）。

### 3.2 行情与指标记录扩展

| 数据表 | 变更方式 | 字段与用途说明 |
| :--- | :--- | :--- |
| `double7_checks` | 新增可选列（两个库都迁移） | 新增 `active_symbol TEXT DEFAULT 'XLK'`、`rsi2 REAL`、`candidates_json TEXT`（以 JSON 保存当日 `XLK/QQQM/SMH` 三只标的的 `close/sma200/low7/high7/rsi2` 快照，便于看板展示与复盘）。旧行保持默认值。 |
| `double7_symbol_marks` | 新增表 | 主键 `(day, symbol)`，记录各标的收盘价；A3 每日写入，主账户暂不写入。 |
| `double7_orders` / `double7_switches` / `double7_notices` | 无需改表结构 | 现有 `sell` / `buy` 列均为自由文本，天然支持 `QQQM`、`SMH` 换仓与计划/成交通知。 |

> 注意：`double7_checks` 增加列后，既有 `INSERT INTO double7_checks VALUES(...)` 必须改为显式列名插入（主账户 `double7.advance()` 与 A3 `advance()` 都要同步修改），否则会因列数不匹配失败。

### 3.3 账户估值逻辑兼容（`account_view`）

- 新增优先路径：按持仓标的查询 `double7_symbol_marks` 中最近有效收盘价（`symbol = state["held"]`）。
- 回退顺序：`double7_symbol_marks` → `double7_marks`（仅适用于 `VOO/SPY/XLK`）→ `state["ref"]`（成交参考价）。
- 使用 `state["ref"]`（成交参考价）估值时沿用现有 `mark_basis="开盘"`；`QQQM/SMH` 在旧 `double7_marks` 中没有价格列，不能只回退到该表，否则会因价格为 `None` 报错。
- 主账户行为保持不变：它有 `double7_marks` 数据，估值路径与现状一致。

### 3.4 若未来合并回主账户（保留方案，本次不执行）

- 使用 `double7_model_change` 增加 `name='a3_pool'`、`first_day=<切换日>`。
- `advance()` 必须**按回放交易日逐日判断**：`day >= first_day` 用 A3 规则，否则用原 `XLK` 规则；不能按「本次运行时间」统一判断，否则补算历史会用错模型。
- 升级当天若已持有 `XLK`，A3 规则会继续持有至其自身 7 日高点，不强制卖出，实现零摩擦过渡。

## 四、核心代码模块改造清单

| 文件路径 | 核心改造点 | 关键实现细节 |
| :--- | :--- | :--- |
| `us_stock_review/a3.py`（新增） | 1. `TARGETS=("XLK","QQQM","SMH")`、`TIE_ORDER`<br>2. `wilder_rsi2(closes)`<br>3. `decision_a3(held, series_map, base)`<br>4. `advance()`：批量拉取三只标的 200 日收盘与次日开盘价，写入 `double7_symbol_marks` 与 `double7_checks`<br>5. `dashboard()` 返回候选快照 | 复用 `double7` 的 `progress/market_due/fetch_series/deliver/history_page` 与 `double7_account` 的资金账本；A3 在独立数据库上实现自己的 `next_run`（按 `job_type='a3'` 读取日志）。出场只要求持仓标的的 200 日数据；入场要求三只齐全；未持有的目标缺数据只跳过该候选，不阻断退出。 |
| `us_stock_review/double7_account.py` | 1. 新增 `double7_symbol_marks` 表<br>2. `DIVIDEND_SYMBOLS` 纳入 `QQQM/SMH`，`record_dividend()` 允许这两只<br>3. `account_view()` 按 §3.3 回退顺序估值 | 主账户不写 `double7_symbol_marks`，行为不变；`sync_splits/sync_dividends` 通过传入 symbols 控制，A3 显式传入目标池，主账户保持原有三只。 |
| `us_stock_review/double7.py` | `advance()` 的 `double7_checks` 插入改为显式列名 | 仅为兼容新增列，不改变决策与账本逻辑。 |
| `us_stock_review/double7_fees.py` | 无需修改核心公式 | 费用计算与标的无关，继续沿用 ARCA 费率表、SEC/TAF 费与单边 `0.05%` 滑点。 |
| `us_stock_review/ndx100_backtest.py` | 补充 `TICKER_NAMES_ZH` | 补充 `"SMH": "半导体ETF"`、`"QQQM": "纳指100ETF(QQQM)"`、`"VOO": "标普500ETF(Vanguard)"`（`QQQ/XLK/SPY` 已存在）。 |
| `us_stock_review/container_scheduler.py` | 1. 新增 `a3_db()`、`run_a3()` 与 `a3_scheduler()`；`run_a3` 在需要时先 `a3.reset_history()` 并从 `START_DAY` 回放<br>2. 新增 `GET /api/a3`（支持 `history_page`）、`POST /api/run/a3` 及 A3 手动交易的 GET/POST/PUT/DELETE 接口<br>3. 新增「Double 7 A3」页签：当日操作条、KPI、三标的指标表、换仓历史（每页 5 笔）与手动交易录入/历史<br>4. 更新 `DASHBOARD_VERSION` | 复用 Double 7 的样式与 iMessage 通道；页面只读 A3 库，不影响现有 Double 7 页；调度器在收盘 20 分钟后与次日开盘 1 分钟后运行，失败 3 分钟重试。手动交易与 A3 系统账户分表，互不覆盖。 |

## 五、异常处理、边界场景与回滚预案

1. **切换当日若账户已持有 `XLK`**：A3 规则会继续持有 `XLK` 直至其达到 7 日收盘新高再切回 `VOO`，不会在升级当天强制卖出（A3 为独立新账户时，从 `CASH → VOO` 开始，不涉及该场景；保留给未来合并主账户）。
2. **行情缺失的分级处理**：
   - 持有进攻标的时，**出场只依赖该标的自身的 200 日收盘序列**；其他未持有目标缺数据时只跳过其入场候选，不阻断退出。
   - 空仓/持底仓时，入场要求 `XLK/QQQM/SMH` 三只均为完整 200 日序列；任一缺失则本次保持底仓并记录原因，不建立新仓，下一次检查重新评估。
   - 底仓/持仓标的本身缺数据时中止本次检查，避免在无法估值或无法判断出场时误操作。
3. **除息日分红与拆股一致性**：`QQQM` 与 `SMH` 均按季度/年度派息，A3 的 `sync_dividends()` 显式传入目标池后自动按除息日前一交易日持股数计入现金账本，并触发 `refresh_pending_costs()` 重算待执行计划股数；拆股同理。
4. **回滚预案（分两种）**：
   - **软回滚（推荐）**：A3 是独立账户与页面，直接停止 A3 调度/隐藏页签即可，已有 A3 账本完整保留可查；现有 Double 7 完全不受影响。
   - **硬回滚（退回旧版代码）**：旧版 `decision()` 只识别 `XLK`。若此时 A3 账户仍持有 `QQQM/SMH`，下一次收盘检查会按 `XLK` 的条件切换到 `XLK`，或直接切回 `VOO`，**不会**等待 `QQQM/SMH` 自身的 7 日高点。因此硬回滚前应先确认 A3 账户为空仓/持有 `VOO/XLK`，或保留 A3 的出场逻辑仅关闭新入场。文中 `DOUBLE7_TARGETS` 配置需在本方案中新增，当前代码并不存在。

## 六、测试验证与上线发布清单

### 6.1 单元测试矩阵（新增 `test_a3.py`）

- `test_decision_tie_break_prefers_lowest_rsi2_then_smh`：多只目标同日触发时选 `RSI(2)` 最低者；`RSI(2)` 相等时按 `SMH → XLK → QQQM` 选择。
- `test_decision_exit_and_lock_while_holding`：持仓达到 7 日高点才回 `VOO`；未达到时锁定不再换仓。
- `test_advance_enters_and_exits_three_target_pool`：从 `CASH → VOO` 建仓、触发 `QQQM` 入场、达到高点回到 `VOO` 的完整回放，并校验候选快照与历史。
- `test_missing_unheld_target_does_not_block_exit`：持有 `QQQM` 且触发 7 日高点时，即使 `SMH` 数据缺失也能正常退出。
- `test_marks_fallback_uses_trade_reference`：`double7_symbol_marks` 缺失时，估值回退到成交参考价而不报错。
- `test_a3_dividend_symbols_accept_qqqm_smh`：验证 `QQQM/SMH` 分红可记账。
- `test_a3_api_endpoint_matches_dashboard`：`/api/a3` 返回与 `a3.dashboard` 一致，包含分页字段。
- `test_bootstrap_replays_from_start_day`：从 `START_DAY` 收盘开始一次性回放多个交易日，首个成交落在下一开盘。
- `test_bootstrap_needed_resets_a_late_start_without_fills`：首次升级时清除晚启动的无成交历史并允许重新回放，完成后写入 `a3_meta` 标记避免重复重建。
- `test_a3_manual_trades_use_separate_ledger`：A3 手动成交写入独立账本，不污染主 Double 7 手动交易。

### 6.2 上线发布步骤

1. 本地运行全量编译与单元测试，确保全部用例通过。
2. 仅暂存本次改动文件并提交至 `master` 分支（不触碰环境配置文件与无关文件）。
3. 推送远端并重建 `us_stock_review` 独立容器。
4. 打开本地看板核对顶部版本号递增、「Double 7 A3」页签正常渲染、现有 Double 7 历史账本无变化。
5. A3 账本从 `START_DAY=2026-11-30` 收盘信号开始回放，首个成交在 2026-12-01 开盘；首次部署自动补齐，之后按三选一规则运行；前 3–6 个月与现有 Double 7 并行对照。

## 七、验证前提与风险提示

1. **样本内选优**：A3 是在同一 10 年窗口、同一批候选中选出的最优变体（同目录研究还比较了 A1/A2/B1–B3/组合方案），正式采用前需补样本外验证、参数邻域稳定性与 Deflated Sharpe / 配对 bootstrap 检验。
2. **基准补充**：研究对照目前只有 SPY，应把 QQQ 买入持有加入同一张表。A3 相对纯 QQQ 的增量约为每年 1–2 个百分点，需同时考虑 130 笔交易带来的滑点与短期资本利得税。
3. **A3 vs A2**：A2（纯 SMH）收益略高、夏普略低，差异在噪声范围内；若目标只是收益，应并列比较 XLK+SMH 去掉 QQQ 的版本。
4. **周期依赖**：2016–2026 是半导体/AI 超级周期，XLK/QQQM/SMH 高度相关；建议补 2000–2012 与 2022 压力段，并做回撤归因。熊市保护版本（A3 + `SPY<SMA200` 切 BIL）尚未测试，建议作为低回撤备选。
5. **独立运行**：A3 以并行模拟账户上线，至少观察 3–6 个月前向表现，不建议直接替换现有 Double 7。
6. **成本与税务**：260 次换仓、单边 0.05% 滑点约对应 10 年 13% 的交易成本拖累；应税账户的短期资本利得税会进一步侵蚀相对 QQQ 的优势。
