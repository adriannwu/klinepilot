# Core-12 条件门控「阻力受阻空」策略设计与开发规范

> 本文档定义将 `Core-12` 日内体系中现有的 **`阻力受阻空`** 从「C 级观察」升级为「**弱势门控条件触发的 B 级做空**」的完整策略铁律、风控参数与工程改造规范，可直接交付另一个 AI 执行开发。

---

## 一、 策略定位与实证依据

- **策略名称**：`阻力受阻空`（条件门控 B 级 T+0 做空）
- **实证依据**（来自 `us_stock_review/data/backtest_report.json`）：
  - 在 1 年日内回测中，`阻力受阻空` 是唯一实现样本内外双正、且胜率最高的形态：样本内 **190 笔胜率 60.5%、+40.91R（均 +0.215R）**，样本外 **121 笔胜率 56.2%、+10.77R（均 +0.089R）**；禁用该形态会导致日内样本外整体转负（`-25.19R ~ -34.04R`）。
  - 同时，10 年全机械日内回测因高频滑点与佣金仍为负期望，因此本策略**定位为弱势日对冲多单损耗的“胜率稳定器”**，而非拉高长期杠杆收益率的主引擎——**只宜人工结合盘口与关键阻力位确认执行，严禁机器全仓自动跟单**。

---

## 二、 三大核心铁律（必须硬编码校验）

### 铁律 1：仅在弱势门控下激活（多头趋势严禁开空）
必须**同时满足**以下两项条件，才允许将 `阻力受阻空` 从 `C 级（观察）` 提升为 `B 级（待触发）`：
1. **指数趋势弱势**：`QQQ 最新收盘价 < QQQ EMA50` **或** 触发熊市门控 `RED_HALT`（`QQQ < SMA200`）；
2. **宏观压制或恐慌升温**：`VIX ≥ 20.0` **或** `10 年期美债收益率（^TNX）≥ 5.0%`。

> **反例约束**：当 `QQQ ≥ EMA50` 且未触发上述宏观高压条件时，所有 `阻力受阻空` 一律保持 **`bias = "观望"`、`grade = "C"`、`status = "观察"`**，禁止开空，防止大盘多头趋势中逆势做空拉低胜率。

### 铁律 2：只做 T+0、绝不隔夜
- **硬止损**：严格执行 **`0.5 × ATR(14)`**（`stop_loss = R1 + 0.5 × ATR14`），破位即走、绝不扛单。
- **移动保本与止盈**：触及 `T1（1.5R 或 S1）` 减仓 50%，并将余仓保护止损下移至入场均价（保本位）；目标 `T2（2.5R 或 S2）`。
- **尾盘强平铁律**：无论盈亏，所有当日触发的 `阻力受阻空` 仓位必须在 **15:50–15:55 ET 收盘前强制平仓**，绝对不留隔夜空单，彻底规避盘后财报、监管或政策突发利好导致的跳空逼空风险。

### 铁律 3：仓位封顶 `0.25x`
- 即使宏观仓位系数当日处于 `0.50` 或更高，`阻力受阻空` 的建议仓位系数**强制封顶 `0.25x`**（单笔最大风险 = 账户本金 × 1.0% × 0.25）。
- 仅作为弱势日（如非农/高利率冲击导致多单集体扫损时）对冲回撤的战术补充，严禁加杠杆或满仓做空。

---

## 三、 代码改造清单（针对 `us_stock_review`）

### 3.1 配置文件：`us_stock_review/watchlist.json`
在 `risk_config` 中新增 `short_resistance_gate` 配置块：
```json
"short_resistance_gate": {
  "enabled": true,
  "require_qqq_below_ema50_or_sma200": true,
  "min_vix": 20.0,
  "min_us10y_pct": 5.0,
  "upgraded_grade": "B",
  "max_position_scale": 0.25,
  "force_eod_close": true
}
```

### 3.2 信号生成：`us_stock_review/fetch_kline_signals.py`
1. **计算大盘弱势门控状态 `short_gate_active`**：
   - 在 `main()` 中读取 `QQQ` 日线（计算最新 `close`、`ema50`、`sma200`），以及 `^VIX` 最新价与 `^TNX` 最新收益率（若在线拉取失败则回退读取本地 `macro_regime` 最新记录或保守置 `False`）。
   - 判断逻辑：
     ```python
     qqq_weak = (qqq_close < qqq_ema50) or (qqq_close < qqq_sma200)
     macro_stress = (vix_last >= 20.0) or (us10y_last >= 5.0)
     short_gate_active = bool(gate_cfg.get("enabled")) and qqq_weak and macro_stress
     ```
2. **更新 `analyze_ticker()` 中 `阻力受阻空` 分支**：
   - 将 `short_gate_active`（及诊断原因如 `QQQ<EMA50 & VIX=21.7`）传入 `analyze_ticker()`。
   - 当进入 `else` 分支（`setup_type == "阻力受阻空"`）且未被 `disabled_setups` 禁用时：
     - 若 `short_gate_active` 为 `True`：
       - `bias = "空"`
       - `grade = "B"`
       - `status = "待触发"`
       - `trigger = f"[门控B级空|仓位≤0.25x|T+0不隔夜] 反弹至 {r1:.2f} 附近放量滞涨/收长上影线时轻仓试空（{gate_reason}）"`
     - 若 `short_gate_active` 为 `False`：
       - 保持 `bias = "观望"`、`grade = "C"`、`status = "观察"`，并注明 `大盘未触发弱势门控，仅观察不开空`。

### 3.3 纸面结算与盘中监控：`paper_review.py` & `container_scheduler.py`
1. **纸面结算（`paper_review.py`）**：核对并确保 `bias == "空"` / `setup_type == "阻力受阻空"` 的入场区间触发、向上触及 `stop_loss`（亏损 `-1R`）、向下触及 `target_1` / `target_2`（盈利 `+1.5R` / `+2.5R`）及尾盘收盘强平结算公式完全正确，不与多头逻辑混淆。
2. **新增独立页签与版本规范（`container_scheduler.py`）**：
   - **独立页签**：在顶部导航栏新增独立策略页签按钮（`data-tab="short_resistance"`，标题建议 **`阻力受阻空 · B级门控`**），并在主面板新增对应 `<section id="tab-short_resistance">` 独立视图：
     - 顶部展示**实时弱势门控状态栏**：`QQQ vs EMA50/SMA200`、`VIX 实时值`、`10Y 美债收益率` 与门控开关状态（`已激活 · B级允许做空` / `未激活 · 多头禁空观察`）。
     - 展示当日 `Core-12` 中命中 `阻力受阻空` 形态的标的清单（入场阻力区、放量滞涨/长上影线触发条件、`0.5×ATR` 硬止损、T1/T2 目标位、**`≤0.25x` 仓位上限徽章**与 **`T+0 尾盘强平`** 标签）。
     - 底部保留 `1 年实证胜率（60.5% / 56.2%）` 与 **“仅作弱势日对冲与人工结合盘口执行，严禁机器全仓自动跟单”** 显式风控警示。
   - 按 `workflows/klinepilot_versioning` 规则同步递增 `DASHBOARD_VERSION`（当前 `v1.12` → 递增 `+1`，同步更新 `#verPill` 及 `test_a3_2x.py`）。

---

## 四、 验收标准与单元测试要求
1. **单测覆盖**：新增测试验证以下 4 种门控边界场景：
   - `QQQ < EMA50` 且 `VIX = 21.0` → `阻力受阻空` 升为 `bias="空", grade="B", status="待触发"`；
   - `QQQ < EMA50` 且 `^TNX = 5.05%`（VIX=18）→ 同样升为 `B 级空`；
   - `QQQ > EMA50` 且 `VIX = 22.0` → 门控不激活，维持 `bias="观望", grade="C", status="观察"`；
   - `QQQ < EMA50` 且 `VIX = 17.5, ^TNX = 4.2%` → 门控不激活，维持 `C 级观察`。
2. **实盘/盘中联动验收**：确认 `latest_signals.json`、`daily_trade_plan.csv` 及 Google Sheets `Daily_Trade_Plan` 写入字段兼容，且 `paper_review.py` 对空头止损/止盈结算 R 值准确。
3. **测试回归**：在提交前跑通所有单元测试与容器构建检查。
