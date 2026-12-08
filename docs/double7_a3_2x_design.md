# KLinePilot — Double 7 A3 2x（L2：VOO ↔ ROM/QLD/USD 杠杆增强版）技术开发方案

- **版本**：v1.0
- **日期**：2026-12-02
- **适用项目**：KLinePilot（`us_stock_review` 独立 OrbStack 容器服务，端口 `8899`）
- **实施口径**：作为**独立模拟账户与独立看板页签**运行（独立数据库 `data/a3_2x_review.db` 与「Double 7 A3 · 2x」页签），与现有「Double 7 · VOO / XLK」及「Double 7 A3（1x）」完全隔离，互不影响账本、分红、通知与历史记录。

## 一、背景、回测依据与 2x 损耗评估

### 1.1 近 10 年实证对比（2016-12-01 ~ 2026-12-01，2,513 交易日）

使用 Alpaca SIP 含分红与拆股复权日线（`adjustment="all"`）、`t` 日 1x 标的收盘出信号 → `t+1` 日开盘价成交、单边滑点 `0.05%`：

| 策略版本 | $10K 期末 | 10年总收益 | 年化 CAGR | 最大回撤 | 夏普 / Calmar | D7 笔数 / 胜率 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| SPY 买入持有（基准） | $39,221 | +292.2% | 14.65% | -33.8% | 0.86 / 0.43 | — |
| A3 原版 1x（SPY↔XLK/QQQ/SMH） | $66,311 | +563.1% | 20.83% | -32.9% | 0.96 / 0.63 | 130 笔 / 75.4% |
| **L2 · 2x 三选一（SPY↔ROM/QLD/USD）** | **$199,140** | **+1,891.4%** | **34.88%** | **-40.2%** | **0.98 / 0.87** | **130 笔 / 74.6%** |
| L5 · 3x 三选一（SPY↔TECL/TQQQ/SOXL） | $453,875 | +4,438.7% | 46.46% | -55.3% | 0.98 / 0.84 | 130 笔 / 71.5% |

- **选型理由**：L2（2x 三选一）的夏普（`0.98`）与 Calmar（`0.87`）均为全组最高；期末资产是 1x 原版的 **3 倍**，而最大回撤仅增加 7.3 个百分点（`-32.9% → -40.2%`），远优于单押 3x 半导体 `SOXL`（`-80.6%`）与 3x 三选一（`-55.3%`）。

### 1.2 2x 杠杆 ETF 损耗机制与控制

1. **费用与融资成本（已含在真实复权价中）**：`ROM / QLD / USD` 管理费率约 `0.95%/年`，叠加互换隐含融资成本；但 L2 全年仅约 25%–30% 交易日持有 2x 标的，其余时间持有 `VOO`（费率 `0.03%`），折算到组合年均拖累约 `1.3%–1.8%`，且 10 年回测结果已完全扣除该部分损耗。
2. **波动率损耗（Volatility Decay）**：日频再平衡的理论波动率损耗与 $L(L-1)\sigma^2/2$ 成正比，2x 的损耗系数为 `1`（仅为 3x 系数 `3` 的三分之一）。L2 通过「仅在 1x 标的 `> SMA200` 牛市期入场 + 创 7 日新高即离场（平均持仓 6–8 交易日）」避免长期横盘震荡与熊市深套。
3. **实盘额外摩擦（需在系统与风控中显式处理）**：`ROM` 与 `USD` 的日均流动性低于 `QLD`，开盘竞价滑点可能高于 `0.05%`，建议模拟器与实盘评估均保留滑点敏感性参数（默认 `0.05%`，可对照 `0.10%–0.15%`）。

## 二、核心设计原则：信号层与执行层解耦

为避免 2x 杠杆 ETF 自身拆股与波动率衰减扭曲 200 日均线，L2 严格采用 **「1x 信号层 + 2x 执行层」** 双层映射：

| 角色 | 1x 信号标的（计算 SMA200 / LOW7 / HIGH7 / RSI2） | 2x 执行标的（实际买卖、估值、分红、拆股） | 同日多触发优先级（RSI2 相同时） |
| :--- | :--- | :--- | :---: |
| 底仓 | `VOO` | `VOO` | — |
| 半导体进攻 | `SMH` | `USD`（ProShares 2x 半导体） | `0`（最高） |
| 科技进攻 | `XLK` | `ROM`（ProShares 2x 科技） | `1` |
| 纳指进攻 | `QQQM` | `QLD`（ProShares 2x 纳指 100） | `2` |

### 状态转移规则
- **建仓初始化**：`CASH → VOO`（首个收盘确认计划，次日开盘买入 `VOO`）。
- **入场条件（当前持有 `VOO`）**：扫描 `XLK / QQQM / SMH` 三只 1x 信号标的；若至少 1 只满足 `Close > SMA200` 且 `Close == LOW7`，按 `(RSI2 升序, 优先级 SMH → XLK → QQQM)` 选出唯一信号标的 `sig`，次日开盘卖出 `VOO`、买入 `EXEC_MAP[sig]`（`ROM / QLD / USD`）。
- **持仓锁定与出场（当前持有 `ROM / QLD / USD`）**：通过反向映射 `SIGNAL_MAP[held]` 找到对应的 1x 信号标的 `sig`；仅当 `sig` 的收盘价满足 `Close == HIGH7` 时，次日开盘全仓卖回 `VOO`；未达 7 日高点前锁定持仓，不中途换仓。

## 三、架构复用与代码改造清单

为避免复制粘贴大量重复逻辑，推荐将 `a3.py` 中与标的配置相关的参数抽离为策略配置对象，再由薄包装模块 `a3_2x.py` 复用 95% 核心回放与账本逻辑：

| 文件路径 | 改造内容 | 关键细节 |
| :--- | :--- | :--- |
| `us_stock_review/a3_2x.py`（新增） | 定义 L2 策略配置与入口：<br>1. `SIGNAL_TARGETS = ("XLK", "QQQM", "SMH")`<br>2. `EXEC_MAP = {"XLK": "ROM", "QQQM": "QLD", "SMH": "USD"}`<br>3. `SIGNAL_MAP = {"ROM": "XLK", "QLD": "QQQM", "USD": "SMH"}`<br>4. `LABEL = "Double 7 A3 2x"`、`START_DAY`、`RULESET` | `decision_a3_2x(held, signal_series_map, base="VOO")` 内部直接复用 `a3.decision_a3(SIGNAL_MAP.get(held, held), ...)`，再将返回的目标通过 `EXEC_MAP` 映射为交易标的；`advance()` 拉取 1x 信号序列（200 日）和 2x 执行标的的当日收盘/次日开盘价，分别写入 `double7_checks`（记录 1x 指标快照）与 `double7_symbol_marks`（记录 2x 估值收盘价）。 |
| `us_stock_review/double7_account.py` | 扩展允许分红与拆股同步的标的集合 | `DIVIDEND_SYMBOLS` 增加 `"ROM"`, `"QLD"`, `"USD"`；`account_view()` 已支持优先读 `double7_symbol_marks`，天然兼容 2x 标的估值与拆股复权。 |
| `us_stock_review/ndx100_backtest.py` | 补充 `TICKER_NAMES_ZH` 中文映射 | 新增 `"ROM": "2倍做多科技ETF"`、`"QLD": "2倍做多纳指100ETF"`、`"USD": "2倍做多半导体ETF"`。 |
| `us_stock_review/container_scheduler.py` | 1. 新增 `a3_2x_db()`（指向 `data/a3_2x_review.db`）、`A3_2X_LOCK`、`run_a3_2x()` 与 `a3_2x_scheduler()`<br>2. 新增 API：`GET /api/a3-2x`、`POST /api/run/a3-2x` 及手动交易 CRUD（允许 `VOO/ROM/QLD/USD`）<br>3. 前端新增「Double 7 A3 · 2x」页签，展示 1x 信号指标表（标注对应 2x 执行标的）、模拟账户净值/回撤、换仓历史与手动账本<br>4. 递增 `DASHBOARD_VERSION`（`+1`） | 调度时间与 A3 相同（美东收盘后 20 分钟 + 次日开盘后 1 分钟）；iMessage 推送文案清晰标注 `[Double 7 A3 2x]` 及「信号标的 → 执行标的」（例如 `SMH 触及7日低点 → 次日开盘买入 USD`），避免与 1x A3 混淆。 |
| `us_stock_review/test_a3_2x.py`（新增） | 覆盖 L2 核心状态机、信号/执行解耦与边界场景 | 见第四节测试矩阵。 |

## 四、异常处理与实盘风控机制

1. **双层行情缺失处理**：
   - 持有 2x 进攻标的（如 `USD`）时，出场判断仅依赖对应 1x 标的（`SMH`）的 200 日收盘序列 + `USD` 与 `VOO` 的次日开盘价；其他未持有标的缺失不阻断退出。
   - 持有 `VOO` 准备入场时，要求 `XLK/QQQM/SMH` 均具备完整 200 日序列，且命中的 `EXEC_MAP[sig]` 具备当日收盘价用于预算估算；缺失时保持 `VOO`，任务记录等待原因并重试。补齐后，开盘前生成正常计划。开盘后生成的信号与成交标记为历史复算，历史通知自动过期。已写入旧版账本的检查保留原记录。
2. **流动性与开盘跳空保护（实盘执行提示）**：
   - `ROM` / `USD` 盘口深度弱于 `QLD` 和 `VOO`，建议实盘下单采用 **开盘后 1–3 分钟限价单（Limit Order）** 或 **MOO（Market-on-Open）**，避免盲目市价单遭遇开盘瞬时宽点差。
3. **拆股与季度分红**：
   - ProShares 2x ETF 历史上发生过多次正向拆股（如 `QLD`、`USD`、`ROM`），且按季派息；`advance()` 每次运行前显式对 `("VOO", "ROM", "QLD", "USD")` 调用 `sync_splits` 与 `sync_dividends`，确保股数与现金账本精确对齐。
4. **仓位与回撤纪律**：
   - 历史最大回撤为 `-40.2%`，实盘建议将 L2 定位为**激进进攻账户**（建议占总投资资金的 `20%–40%`），其余资金保留在 `1x A3` 或 `VOO` 底仓中，以控制总资产层面的最大回撤。

## 五、测试矩阵与上线验收清单

### 5.1 单元测试（`test_a3_2x.py`）
- `test_signal_to_exec_mapping_and_tie_break`：1x `SMH/XLK/QQQM` 同日触发时按 `RSI(2)` 最低选出，映射为 `USD/ROM/QLD`；`RSI(2)` 相同时按 `SMH→XLK→QQQM`（即 `USD→ROM→QLD`）。
- `test_exit_uses_1x_high7_and_locks_position`：持有 `USD` 时仅看 `SMH` 是否创 7 日新高；未达标时即使 `QQQM` 出低点也锁定不动。
- `test_advance_records_1x_indicators_and_2x_fills`：验证 `double7_checks` 保存 1x 指标快照，`double7_orders` / `double7_symbol_marks` 以 2x 标的真实开盘/收盘价结算。
- `test_missing_unheld_target_does_not_block_exit`：持有 `QLD` 时即使 `SMH` 或 `USD` 行情缺失，仍可按 `QQQM` 7 日高点正常退回 `VOO`。
- `test_a3_2x_isolated_from_a3_and_double7`：独立数据库 `a3_2x_review.db` 与独立手动账本不污染现有 `a3_review.db` 与 `market_review.db`。

### 5.2 上线验收
1. 本地通过 `py_compile` 与全量 `unittest`（含 `test_a3_2x.py`）。
2. 提交并重建容器后，确认看板版本 `+1`、「Double 7 A3 · 2x」页签正常展示、API `/api/a3-2x` 返回正常，且原 Double 7 与 1x A3 账本零变动。
3. 与 1x A3 并行运行模拟盘观察 1–3 个月，核对实盘开盘成交价与模拟滑点偏差后再决定真金白银配比。
