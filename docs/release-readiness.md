# 公开发布前审查

## 当前目录

看板和脚本以项目目录为基准，独立使用本地行情与数据库。无凭据启动时可看空白模拟账本和合成离线对比报告。后台任务默认为关闭，启用后只推进研究和模拟交易。iMessage、Tailscale 和 AI 是可选配置。Google Sheets 文档描述的是外部工作流，默认配置使用 SQLite。

原始历史报告与研究快照放在忽略的 `data/reports/` 和 `data/research/`。历史报告保留原内容，生成新报告前请备份旧文件。新的离线演示使用人工构造的净值。Git 与 Docker 均忽略运行目录、配置、SQLite、日志、缓存和 CSV 导出。

## 暂存区与历史

检查时没有 Git 提交和引用，当前目录已有初始暂存区，含旧版文档和历史快照。原暂存文档含一个 Google Sheets 文档标识，工作树已替换为示例。索引文件受环境保护，更新尝试被拒绝。目前的暂存区不可作为发布快照。

在有写权限的独立目录更新暂存区，逐文件核查后再决定是否提交。更稳妥的做法是从已清理的工作树导出新快照，排除 `.git` 和所有忽略项，只有经权利人确认后才初始化公开仓库。可以用 `git add -A` 更新现有索引，通过 `git diff --cached --name-status` 核对文件名，用 `git ls-files -ci --exclude-standard` 确认没有已暂存的忽略文件，并重新扫描新索引的敏感信息和历史快照。旧对象可能仍存在本地对象库。

## 权利人应确认的事项

| 内容 | 当前证据与待确认项 |
| --- | --- |
| 代码、文档、策略规则 | 文件树包含 Apache 2.0 文本。需要确认原项目权属、独立目录的公开发布权限、许可证选择、版权声明及第三方贡献者的授权。 |
| Python 直接依赖 | `cryptography` 50.0.2 声明 Apache-2.0 或 BSD-3-Clause。上游 `yfinance` 声明 Apache-2.0。依赖由包管理器安装。如发布预构建镜像，另核对传递依赖、基础镜像和随包声明。 |
| 行情及快照 | Alpaca、Yahoo Finance、Finnhub 的行情和第三方分发权限受账户条款约束。真实行情默认由用户在符合服务条款时自行获取。逐日净值、估值、回放、统计和报告再分发前，确认供应商许可及研究成果权属。近期报告、行情衍生序列和个人复盘归档在本地。仓内设计说明保留部分汇总研究数字，发布前也请确认公开范围。 |
| 图片与图表 | 当前候选快照未发现独立图片资产。默认报告图表用 HTML 和浏览器 SVG 绘制，使用合成数据。历史报告中的图表仍随真实快照审查。 |
| 在线文档 | 核对已替换标识对应表格的访问共享范围。若该表格通过链接公开，应按原权利人要求收紧访问。 |

上游资料：[cryptography](https://pypi.org/project/cryptography/50.0.2/) · [yfinance 许可证](https://github.com/ranaroussi/yfinance/blob/main/LICENSE.txt) · [Alpaca Market Data](https://alpaca.markets/disclosures/market-data) · [yfinance 数据使用说明](https://pypi.org/project/yfinance/) · [Finnhub 条款](https://finnhub.io/terms-of-service)。
