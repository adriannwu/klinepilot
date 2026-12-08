# 贡献说明

用 Python 3.11 或 3.13 建立虚拟环境并安装 `requirements.txt`。提交前运行 `python -m unittest discover -v`，启动或部署变更还应运行 `docker compose config --quiet`。测试使用本地合成数据或 mock，模拟撮合和行情接入应使用可重复的样本。

请说明改动影响的入口、验证步骤和结果。策略变更请注明规则、样本窗口、基准、复权和费用口径。样例使用假密钥和保留示例域名，真实数据及个人配置存放在本地 `data/`。
