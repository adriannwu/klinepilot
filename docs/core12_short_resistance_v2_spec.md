# Core-12 阻力受阻空（`tab=short_resistance`）v2 改造需求文档

- **目标版本**：`DASHBOARD_VERSION` 从 `v1.14` 升级至 `v1.15`
- **前置基准**：`us_stock_review/docs/core12_short_resistance_spec.md`（commit `801bfdc`）与初版实现（commit `baa876c`）
- **核心问题**：当前 `tab=short_resistance` 仅是一个 15 行的静态规则说明 + 7 列基础表格。当 `latest_signals.json` 未刷新或缺少 `short_resistance_gate` 时，页面全部显示“待补 / 未激活”；且缺少现价距离、`0.25x` 仓位股数计算、门控逐项亮灯拆解和 `paper_opportunity` 纸面复盘闭环，无法作为独立交易驾驶舱使用。

---

## 一、必须坚守的三条业务铁律（不可改动）

1. **弱势门控铁律**：仅当 `(QQQ < EMA50 或 QQQ < SMA200)` **且** `(VIX >= 20.0 或 US10Y >= 5.0%)`，同时 `watchlist.json` 启用 `short_resistance_gate` 且未禁用 `阻力受阻空`、且门控数据时效有效（`plan_date >= 当日` 且 `as_of == last_close`）时，才允许激活为 **B 级可做空**；其余情况一律压回 **C 级观察**（`bias="观望"`）。
2. **T+0 绝不隔夜**：硬止损为阻力位上方 `0.5×ATR`；到 `T1` 减半并将余仓止损移至入场均价；常规交易日 `15:50–15:55 ET` 强平（提前收盘日提前 5–10 分钟）。
3. **仓位封顶 `0.25x` + 人工确认**：单笔最大仓位比例锁死 `<= 0.25x`（不得超过），必须人工核对盘口放量滞涨/长上影与可借券后再下单，严禁自动全仓跟单。

---

## 二、后端改造要求（`us_stock_review/container_scheduler.py`）

在 `_build_dashboard_payload()` 中增强返回字段，确保前端既有实时数据，也有清晰兜底与完整计算：

### 1. `short_resistance_gate` 兜底与逐项拆解（`checks`）
- 若 `latest_signals.json` 中缺少 `short_resistance_gate` 或关键行情字段为 `None`，后端需从 `kline_levels`（`QQQ` 最新收盘、均线）及 `overview` / 本地最新快照中**兜底填充展示数值**（`qqq_close`、`ema50`、`sma200`、`vix`、`us10y_pct`、`as_of`），消除页面“待补”空白。
- **安全边界**：若门控数据来自兜底或已过期（不满足 `plan_date >= today` 且 `as_of == last_close`），`active` 必须保持 `False`，并在 `data_status` 中明确标为 `"stale"` 或 `"fallback"`（实时有效扫描标为 `"live"`），`reason` 提示“门控快照待刷新（仅参考历史行情，不开空）”。
- 新增 `checks` 子对象，供前端逐项亮灯：
  - `trend_weak`: `{"ok": bool, "qqq_vs_ema50_pct": float|None, "qqq_vs_sma200_pct": float|None}`
  - `macro_stress`: `{"ok": bool, "vix_ok": bool, "vix_gap": float|None, "yield_ok": bool, "yield_gap": float|None}`
  - `config_enabled`: `bool`（配置启用且未禁用 `阻力受阻空`）

### 2. 候选信号增强字段（`signals` 中 `setup_type == "阻力受阻空"`）
在返回给前端的 `intraday.signals`（或独立的 `short_resistance_payload.candidates`）中，为每条 `阻力受阻空` 记录补充以下计算字段：
- `current_price`: 优先取 `kline_levels[ticker].close`（或最新实时报价）。
- `dist_to_entry_pct`: 现价到阻力入场区下沿 `entry_low` 的距离百分比 `(entry_low - current_price) / current_price * 100`；若现价已在 `[entry_low, entry_high]` 区间内则记为 `0.0` 并标 `in_zone: true`。
- `rr_ratio`: 若原信号无有效值，按 `(entry_mid - target_1) / (stop_loss - entry_mid)` 补充。
- `sizing`: 按 `watchlist.risk_config` 中的账户净值（默认 `100000`）与 `max_position_scale = 0.25` 计算：
  - 单股止损风险 `risk_per_share = max(0.01, stop_loss - entry_mid)`
  - 风险预算上限 `max_risk_usd = equity * risk_per_trade * 0.25`（如 `risk_per_trade` 未配则取 `0.01`）
  - 名义市值上限 `max_notional_usd = equity * 0.25`
  - `suggested_shares = int(min(max_risk_usd / risk_per_share, max_notional_usd / entry_mid))`
  - `notional_usd = round(suggested_shares * entry_mid, 2)`
  - `max_loss_usd = round(suggested_shares * risk_per_share, 2)`

### 3. 纸面战绩与历史复盘聚合（`short_resistance_paper`）
从本地 SQLite（`paper_opportunity` 与 `paper_round` 表，`setup = '阻力受阻空'`）读取并随 `/api/dashboard` 返回 `short_resistance_paper`：
- `summary`: `{total, settled, pending, wins, losses, win_rate_pct, total_r, current_round, live_target}`
- `recent_trades`: 最近 10 条已冻结/已结算的 `阻力受阻空` 记录（`day`, `ticker`, `grade`, `entry_zone`, `result`, `pnl_r` 或退出原因摘要，按日期倒序）。
- 若数据库表暂无记录或尚未产生结算单，返回零值结构而非报错。

---

## 三、前端改造要求（`us_stock_review/container_scheduler.py` `#tab-short_resistance`）

保持与现有 `tab-a3`、`tab-double7`、`tab-intraday` 一致的视觉风格（复用现有 `.d7-today`、`.panel`、`.sub-header`、`.badge`、`.table-wrap` 等 CSS 类，不引入重型外部依赖）：

### 1. 顶部今日决策横幅
- 参照 `.d7-today` 样式展示当前总状态：
  - **已激活（B 级）**：红色/警示高亮，明确提示“弱势门控已激活 · 允许按 0.25x 仓位人工确认做空 · 15:50–15:55 ET 强平”。
  - **未激活（C 级）**：中性/灰色提示，明确写出未满足的原因（如“QQQ 仍高于 EMA50”或“VIX < 20 且 10Y < 5.0%”）。
  - **快照待刷新（stale/fallback）**：黄色提示“门控快照待刷新，当前仅展示最近收盘参考，禁止 B 级开空”。
- 右侧/副行显示：**当前候选数**、**已进入阻力区数**、**最近检查时间（ET）**。

### 2. 三栏门控条件亮灯卡
使用 3 列响应式网格卡片，直观拆解门控状态：
1. **趋势门控（需满足其一）**：显示 `QQQ 现价`、`EMA50`（及偏离%）、`SMA200`（及偏离%），各自标出 `达标` / `未达标` 徽章。
2. **宏观压力门控（需满足其一）**：显示 `VIX`（阈值 `≥ 20.0` 及差值）与 `US10Y`（阈值 `≥ 5.00%` 及差值），各自标出 `达标` / `未达标` 徽章。
3. **风控与执行铁律**：固定展示 `T+0 尾盘强平 (15:50–15:55 ET)`、`0.5×ATR 硬止损`、`仓位封顶 ≤0.25x`、`仅人工确认（禁自动跟单）`。

### 3. 候选执行与仓位计算表
在现有表格基础上升级为实战执行表：
- 列字段：`标的 | 计划日（美东） | 级别 / 状态 | 现价 / 距入场区 | 阻力入场区 | 硬止损（0.5×ATR） | T1 / T2 | 盈亏比 | 建议空单股数 / 占用资金 / 最大亏损 | 人工确认条件`
- **交互高亮**：
  - 现价已进入阻力区（`in_zone === true`）或距离入场区 `<= 1.0%` 的行增加醒目标记（如 `接近触发` / `已入区` 徽章）。
  - 仅在 `gate.active === true && grade === 'B'` 时高亮可做空；否则清楚标示 `C / 观察（不开空）`。
- **空数据兜底**：若当前 `plan_date` 无 `阻力受阻空` 信号，明确显示“今日核心 12 标的中无阻力受阻空候选形态”，并可折叠/附带显示最近一次扫描到的观察记录。

### 4. 纸面战绩与历史复盘面板
- 顶部对比条：左侧展示 **1Y 规范回测基准**（样本内 `190 笔 / 60.5% / +40.91R`；样本外 `121 笔 / 56.2% / +10.77R`），右侧展示 **本地纸面模拟跟踪（`paper_opportunity`）**（累计已结算笔数、胜率、总 R、当前轮次状态）。
- 下方展示最近 10 笔 `阻力受阻空` 纸面记录表；若暂无已结算记录，显示清晰的引导提示（“门控尚未触发或未触及入场区，暂无已结算纸面单”）。

---

## 四、验收与约束

1. **版本递增**：`us_stock_review/container_scheduler.py` 中 `DASHBOARD_VERSION` 必须更新为 `"v1.15"`。
2. **测试覆盖**：
   - 运行现有 `pytest`（特别是 `us_stock_review/test_short_resistance.py`）必须全部通过，验证门控失效/过期时仍强制降回 `C / 观察`。
   - 新增测试用例验证：
     1. `latest_signals.json` 缺少 `short_resistance_gate` 时，`_build_dashboard_payload()` 能兜底填充行情且保持 `active=False`、`data_status="fallback"`；
     2. 门控激活时，`suggested_shares`、`notional_usd`、`max_loss_usd` 严格受 `0.25x` 仓位上限约束；
     3. `short_resistance_paper` 能正确从 `paper_opportunity` 聚合返回（含空表兜底）。
3. **目录边界**：仅修改 `us_stock_review/` 下相关文件，严禁修改或暂存 `hk_strategy_monitor/`、`cn_stock_strategy/`、`docs/tailscale-relay/` 等无关目录文件。
