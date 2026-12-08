# 本地运行

当前项目为 Python 3.11 纯标准库工程（零第三方依赖），当前执行环境不提供 Docker，无需创建 `.venv`，也不要运行 `pip` / `uv install` 或 `docker compose`。

直接运行测试（0 秒启动）：

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

若当前环境已预装 `pytest`，也可直接运行：

```sh
PYTHONPATH=src python3 -m pytest -q
```

请优先使用仓库自带的 CLI 子命令（如 `demo`/`degraded`、`fault-replay`、`bench`、`eval`）进行终端探测、压测与对抗验证；启动服务时直接沿用 README 里的本地命令，去掉 `docker compose exec -T app`。

断点续跑与存档节奏相关命令：

```sh
# 注入夜间掉电并输出可复查对齐单（退出码 0=对齐，2=偏离或越预算）
PYTHONPATH=src python3 -m tea_wither_feats.cli fault-replay probe_outage_and_leak.json --interval 2 --crash-at 2
# 多档存档间隔的恢复跨度 / 落盘开销 / 资源占用权衡
PYTHONPATH=src python3 -m tea_wither_feats.cli bench probe_outage_and_leak.json --intervals 1 8 32 128
# 生成 Markdown + JSON 完整对齐单到 docs/
PYTHONPATH=src python3 scripts/generate_recovery_sheet.py --events 400 --crash-at 200
```
