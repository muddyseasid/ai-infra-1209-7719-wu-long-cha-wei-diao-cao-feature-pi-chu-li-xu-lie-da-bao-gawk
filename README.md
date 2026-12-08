> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 乌龙茶萎凋槽推荐特征版本兼容与温湿探头兜底引擎 (`tea_wither_feats`)

面向乌龙茶制茶工艺师的纯 Python 3.11 标准库萎凋槽在线特征服务。系统在晒青与室内萎凋阶段对多代契约演进、时间防穿越、Welford 统计归约与温湿探头断流三级兜底提供可复现、可审计的特征帧。

## 模块布局

- `configs/`：`wither_policy.json`（契约分箱、探头物理界限与特征 DAG）及 `wither_seed.json`（各茶青品种历史基线统计量）
- `src/tea_wither_feats/`：
  - `wither_journal_db.py`：SQLite WAL 版本库、缓存失效表与原子导出
  - `tea_feat_vault/`：失水率契约升版、特征依赖 DAG 环检与乐观锁发布
  - `wither_stream_guard/`：严格 `event_ts <= cutoff_ts` 未来审评标签防穿越护栏
  - `leaf_schema_bridge/`：v1/v2 萎凋特征契约桥接与失水率分箱映射
  - `dewpoint_welford_stat/`：高温高偏置序列 Welford 抗抵消与零方差保护归一化
  - `probe_outage_mux/`：主探头断流/超界漂移的三级兜底（主探头 -> 邻槽插值 -> 品种基线）
  - `trough_batch_pack/`：单槽与混批严格一致的特征帧打包器
  - `oolong_feat_audit/`：特征帧审计账本、失效标记与不可写路径降级保护
  - `tea_drift_eval/`：特征漂移 PSI 评测、空集防除零与未来标签隔离验证
  - `wither_recovery_journal/`：夜间掉电断点续跑、分段 Welford 归约、原子高频存档与可复查对齐单
  - `pipeline.py`、`cli.py`、`server.py`：管线编排、命令行工具与 HTTP JSON 接口
- `sample_data/`：常规多槽混合契约样本、探头断流与未来穿越诱饵样本、v3 契约升版样本
- `docs/`：`DESIGN.md`、`SPEC.md`、`RECOVERY.md` 与断点续跑对齐单 `RECOVERY_ALIGNMENT_SHEET.md`
- `tests/`：各子包独立单元测试与端到端集成测试

## 快速运行

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m tea_wither_feats.cli demo
PYTHONPATH=src python3 -m tea_wither_feats.cli degraded
PYTHONPATH=src python3 -m tea_wither_feats.cli fault-replay probe_outage_and_leak.json --interval 2 --crash-at 2
PYTHONPATH=src python3 -m tea_wither_feats.cli bench probe_outage_and_leak.json --intervals 1 8 32 128
PYTHONPATH=src python3 scripts/generate_recovery_sheet.py --events 400 --crash-at 200
PYTHONPATH=src python3 -m tea_wither_feats.server --host 0.0.0.0 --port 8000
```

## 容器运行

```bash
docker compose up --build -d
curl -s http://127.0.0.1:20219/healthz
curl -s http://127.0.0.1:20219/routes
```
