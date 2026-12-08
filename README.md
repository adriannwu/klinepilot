# KLinePilot · K线领航

KLinePilot 是本地运行的美股研究和模拟交易工作台。它提供核心标的日内与日 K 信号、纳指选股、Double 7 / A3、海龟突破、月度动量、核心卫星和双引擎模拟账本，以及历史回测和离线策略比较。

| 结果 | 如何解读 |
| --- | --- |
| 模拟成交 | 自动任务按策略与撮合规则更新本地模拟账本。独立手工账本可记账。 |
| 历史回测 | 使用指定历史窗口、数据口径和成本假设重放策略。 |
| 未来情景推演 | 基于情景假设的分布估计，反映模型条件下的可能结果。 |
| 合成演示 | 人工构造的少量净值，仅用于浏览比较图表。 |

## 启动

在 macOS 启动 OrbStack 并选用其 Docker context。在 Windows 启动 Docker Desktop、使用 Linux 容器，从 PowerShell 进入项目根目录。两者均使用支持可选 `env_file` 的 Docker Compose v2.24+，执行相同命令。

```sh
docker compose config --quiet
docker compose up -d --build --wait
docker compose ps
```

打开 [看板](http://127.0.0.1:8899/) 或 [离线策略对比](http://127.0.0.1:8899/comparison-standalone)。也可以直接用浏览器打开 [单文件演示报告](reports/klinepilot_comparison.html)。首次启动需要下载镜像和 Python 依赖。启动后的看板、空白模拟账本和演示报告可离线使用。后台行情任务默认暂停。

若主机端口冲突，将 `.env.example` 复制为 `.env`，设置 `KLINEPILOT_PORT=8900`，重新执行启动命令，改用 8900 访问。端口映射绑定在回环地址。

### Python 本地运行

使用 Python 3.11 或 3.13。以下命令适用于 macOS/Linux。在 Windows 使用 `py -3.11 -m venv .venv` 创建环境，并用 `.\.venv\Scripts\python.exe` 替代下方的 `.venv/bin/python`。

```sh
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m unittest discover -v
.venv/bin/python container_scheduler.py
```

## 配置和持久化

| 用途 | 设置 |
| --- | --- |
| 实时行情与扫描 | 需要联网。部分路径支持 Yahoo Finance；Alpaca 功能需要 `APCA_API_KEY_ID`、`APCA_API_SECRET_KEY` 及账户对应的 SIP/IEX 权限。Finnhub 报价路径可填 `FINNHUB_API_KEY`。数据源的复权、覆盖和时效各有差异。 |
| 后台模拟 | Compose 在 `.env` 设置 `KLINEPILOT_ENABLE_SCHEDULER=true`。Python 直接启动请通过进程环境设置。再设 `RUN_ON_START=true` 可启动时执行每日更新。自动化只更新研究结果和模拟账本，现有策略规则决定模拟换仓。 |
| 运行数据 | SQLite、缓存、日志、研究报告和 AI 密钥材料在 `./data/`。Compose 将其挂载到 `/app/data`。Python 本地运行可用 `KLINEPILOT_DATA_DIR`，兼容旧变量 `ORBIT_KLINE_DATA`。相对路径以项目根目录为准。 |
| 策略参数 | `watchlist.json` 提供基线参数。看板中的本地设置随数据目录持久化。 |

定期备份数据目录。模型密钥材料与其加密密钥均在本地数据目录内，按凭据管理备份。

## 回测与本地报告

配置允许使用的行情源后，可从看板运行更新、选股和回测，也可显式运行：

```sh
docker compose exec klinepilot python backtest_and_tune.py
docker compose exec klinepilot python ndx100_backtest.py
docker compose exec klinepilot python research/klinepilot_dual_start_comparison.py --cache-dir /app/data/market-cache/dual-start
```

双起点脚本复用本地缓存，并在缺少标的时请求 Yahoo Finance。运行前核对自动获取权限。输出位于 `data/reports/`，看板优先使用其中的 `klinepilot_comparison.html`。固定输入日期、标的池、复权、成本与缓存可提高可复现性。数据修订或供应商权限变化可能产生不同结果。

本地生成连续历史回放的独立 HTML：

```sh
docker compose exec klinepilot sh -c 'python strategy_simulation_2026.py --continuous --template strategy_simulation_2026.html > /app/data/simulation-build.html && mv /app/data/simulation-build.html /app/data/strategy_simulation_continuous.html'
```

可选用脚本的位置参数传入已有行情快照，或用 `--year 2022`、`--year 2026` 生成单年报告并按年份保存为 `data/strategy_simulation_2022.html`、`data/strategy_simulation_2026.html`。历史研究若另有合法副本，可将 replay、forecast、ranking 的 JSON 以原文件名放在 `data/research/`。四情景推演及部分早期专题研究使用归档快照，当前项目没有这些快照的完整重建流程。若已有合法的 `comparisons.html` 和 `stock_research.html` 专题快照，可放入 `data/research/` 并重启服务。

## 可选集成

- **AI 解读**｜在「配置与日志 → AI 连接」配置自己的模型、端点和密钥，选择要发送给模型的本地研究内容。策略解读及 A3 自动周报各自配置。调用模型会将相应研究数据发送给供应商。
- **iMessage**｜仅 macOS。使用已登录 Messages 的用户运行 `python3 install_imessage_launch_agent.py`，在看板填写自己的收件人、relay 地址及匹配的 `IMESSAGE_RELAY_TOKEN`。容器可使用 `http://host.docker.internal:9911/imessage`，宿主需允许容器访问 relay。直接在 Mac 上运行看板时可使用本机 Messages；Windows 上仍可使用核心看板。
- **Tailscale**｜可在部署机运行 `tailscale serve --bg 8899` 将本地端口代理给获授权的 tailnet 用户。看板允许更新模拟账本和设置，访问范围应只授予受信任用户。
- **Google Sheets**｜可用自有表格手工导入本地 CSV 或自建同步。本项目默认使用 SQLite，未配置 Google Sheets API，也没有内置 Sheets 同步服务。

## 验收、贡献与授权

启动后在 macOS 执行以下命令，在 PowerShell 中用 `curl.exe` 替换 `curl`：

```sh
curl -fsS http://127.0.0.1:8899/healthz
curl -fsS http://127.0.0.1:8899/ -o data/dashboard-check.html
curl -fsS http://127.0.0.1:8899/comparison-standalone -o data/offline-check.html
docker compose exec klinepilot python -m unittest discover -v
```

在浏览器检查首页、净值图和逐年矩阵。验收文件可以保存到忽略的 `data/` 目录（首次启动后已创建）。使用 `docker compose down` 停止服务。

参见 [贡献说明](CONTRIBUTING.md) 与 [发布前审查记录](docs/release-readiness.md)。项目代码与文档按 [Apache License 2.0](LICENSE) 发布。第三方依赖和行情数据各自适用其许可证或供应商条款。公开演示使用合成数据，真实行情、缓存及生成的研究报告默认保存在本地 `data/`。
