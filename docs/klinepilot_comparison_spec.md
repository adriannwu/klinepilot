# KLinePilot（K线领航）全策略收益对比与独立对比页规范

> 本文档为 **KLinePilot（`us_stock_review`）** 独立策略对比页的数据汇总与页面生成规范，可直接交付前端/全栈 AI 生成独立的静态或路由对比页面（参考 `hk_strategy_monitor/reports/qqq_comparison.html` 风格）。
>
> **统一回测基准**：2016-12-01 至 2026-11-30（2,512 个交易日，10 年），初始资金 **`$10,000`**，严格执行收盘信号次日开盘成交（Zero-Lookahead）、单边 5 bps 滑点、IBKR 真实佣金/税费，未满仓现金自动停泊短债 ETF `SHY`（`Core-12 Intraday` 为 T+0 平盘结算、不计过夜 `SHY`）。原始数据快照：`data/research/forecast_5y_report.json`；完整推演：`us_stock_review/docs/all_strategies_5y_forecast.md`。

---

## 一、历史对比与情景推演

以 QQQ 和 VOO 买入持有为基准，展示期末净值、年化收益、最大回撤、夏普比率和交易统计。五年前瞻比较使用 20 日移动分块 Bootstrap，每个情景生成 5,000 条路径，展示基准、乐观、滞胀和首年硬熊四种情景。

公开页面可使用[合成演示报告](../reports/klinepilot_comparison.html)验证净值图与逐年收益的展示。使用有权处理的行情重新生成报告时，将产物保存至本地 `data/reports/`。

## 二、候选组合与股池对比

| 候选组合 | 权重构成 |
|---|---|
| 均衡双引擎 | 50% A3 1x + 50% 月度核卫 |
| 杠杆双引擎 | 50% A3 2x + 50% 月度核卫 |
| 海龟核卫 | 40% VOO + 60% Donchian-20 |
| 三引擎候选 | 35% A3 2x + 35% 月度核卫 + 30% 纯海龟 |

以 177 只股池和 QQQ 门控作比较基线，按相同回测口径评估扩池、缩池及其他门控方案。
---

## 三、历史数据留存与前向实盘台账机制（Google Sheets 架构）

KLinePilot 配套的 Google Sheets《KLinePilot（K线领航）— 美股日交易K线复盘与买卖点数据库》（ID：`YOUR_SPREADSHEET_ID`）与本地 SQLite（`data/market_review.db`）采用**历史追加 + 实时看板分离**设计，确保所有历史信号与复盘结果永久留存：

- **永久追加保存历史台账的页签**：
  - `Daily_Kline_Levels`、`Daily_Trade_Plan`、`Macro_Regime`：按交易日往下追加新行，完整保留每日 K 线、关键支撑阻力与宏观风控参数。
  - `Advice_Review_Log` 和 `Execution_Log` 保存盘前、盘中建议和实盘成交，供日后逐条回顾。
  - `Strategy_Rules_Changelog`：记录策略版本演进（`v1.0 → v1.1 → v1.2`）与统计学调参依据。
  - `Performance_Stats` 区块七（周度复盘历史归档）：每周六自动追加 1 行周度汇总，不覆盖往周。
- **仅展示最新状态的实时看板页签**：`Today_Dashboard`、`Swing_Daily_Strategy` 及 `Performance_Stats` 区块一～六实时联动底层台账。

---

## 四、独立对比页面实现规范

请基于本文档与 `data/research/forecast_5y_report.json` 生成一个**独立的策略收益对比页面**（推荐输出路径：`data/reports/klinepilot_comparison.html` 或在 FastAPI 服务中增加独立静态路由 `/comparison-standalone`），设计要求如下：

1. **视觉与交互风格**：
   - 保持金融投研专业暗色或浅色高对比度卡片风（参考 `hk_strategy_monitor/reports/qqq_comparison.html`），无多余营销废话，数据优先、数字右对齐、等宽数字字体（`tabular-nums`）。
   - **顶部 KPI 摘要条**：根据当前报告计算基准年化收益、最高夏普比率、最高年化收益和最低回撤。
2. **五大核心模块**：
   - **模块 1 · 核心梯队**：以可折叠卡片展示报告中各策略的评级和关键指标。
   - **模块 2 · 全量 19 条策略 10 年对比总表（支持交互排序与梯队筛选）**：列包含策略名、评级标签、10Y 期末、10Y CAGR、领先 QQQ (pp)、最大回撤、Sharpe、Sortino、前 5 年 CAGR、后 5 年 CAGR、衰减诊断、笔数/胜率；支持按 `全部 / S+A级 / 跑赢QQQ / 基准` 过滤，以及点击表头升/降序排列。
   - **模块 3 · 未来 5 年（2027–2031）四情景前瞻切换器**：提供 Tab 切换（`基准中性 B` / `乐观延续 A` / `滞胀逆风 C` / `首年硬熊 D`），动态刷新表格指标并绘制 **P50 年化 vs P90 回撤散点图/气泡图**（可用原生 SVG 或轻量 Chart.js CDN）。
   - **模块 4 · `Donchian-20` 股池边界与候选组合对比**：并列展示 177 股池 vs 扩/缩池对比表，以及均衡双引擎 / 杠杆双引擎 / 海龟核卫 / 三引擎（待验证）卡片。
   - **模块 5 · 数据口径与历史留存说明**：简要说明 Zero-Lookahead、5 bps 滑点、`SHY` 现金停泊及 Google Sheets 历史追加留存机制。
3. **数据绑定优先级**：
   - 优先从 `forecast_5y_report.json` 动态读取或内嵌为 `const REPORT_DATA = ...` 离线单文件 HTML，确保脱离后端服务也能双击直接在浏览器打开查看。
