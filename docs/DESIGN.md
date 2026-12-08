# 乌龙茶萎凋槽推荐特征版本兼容与温湿探头兜底引擎 设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐
- 工程定位：面向乌龙茶晒青萎凋槽推荐模型的在线特征服务，通过契约指纹传播、严格时间窗防穿越与三级探头兜底保障特征帧稳定输出。
- 目标场景：制茶师傅依据萎凋槽温湿度、失水率与露点差推荐翻青或入摇青机时机时，在旧版传感报文兼容与局部探头断流下维持高质量特征服务。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `tea_feat_vault` | 失水率契约升版、特征依赖 DAG 环检与乐观锁发布 | `CLI contract-upgrade` / `POST /api/contract/upgrade` | `src/tea_wither_feats/tea_feat_vault/service.py` | `tests/test_tea_feat_vault.py` |
| `wither_stream_guard` | 严格 `cutoff_ts` 截断与未来成茶审评标签隔离 | `POST /api/stream/guard` | `src/tea_wither_feats/wither_stream_guard/service.py` | `tests/test_wither_stream_guard.py` |
| `leaf_schema_bridge` | v1/v2 萎凋字段契约桥接与失水率分箱离散化 | `POST /api/schema/bridge` | `src/tea_wither_feats/leaf_schema_bridge/service.py` | `tests/test_leaf_schema_bridge.py` |
| `dewpoint_welford_stat` | 单趟 Welford 温湿统计归约与零方差稳定归一化 | `POST /api/stats/welford` | `src/tea_wither_feats/dewpoint_welford_stat/service.py` | `tests/test_dewpoint_welford_stat.py` |
| `probe_outage_mux` | 探头断流与漂移异常识别及三级空间/历史基线兜底 | `POST /api/probe/mux` | `src/tea_wither_feats/probe_outage_mux/service.py` | `tests/test_probe_outage_mux.py` |
| `trough_batch_pack` | 萎凋槽特征帧打包与单条/拼批一致推理输出 | `POST /api/features/pack` | `src/tea_wither_feats/trough_batch_pack/service.py` | `tests/test_trough_batch_pack.py` |
| `oolong_feat_audit` | 特征构帧审计账本、契约失效追踪与原子导出 | `GET /api/audit/frames` / `CLI inspect` | `src/tea_wither_feats/oolong_feat_audit/service.py` | `tests/test_oolong_feat_audit.py` |
| `tea_drift_eval` | PSI 特征漂移核验、空集防护与未来标签零泄露测试 | `POST /api/eval/drift` / `CLI eval` | `src/tea_wither_feats/tea_drift_eval/service.py` | `tests/test_tea_drift_eval.py` |
| `wither_recovery_journal` | 夜间掉电断点续跑、分段 Welford 归约、原子高频存档与可复查对齐单 | `CLI fault-replay` / `CLI bench` | `src/tea_wither_feats/wither_recovery_journal/service.py` | `tests/test_wither_recovery_journal.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 派生特征图成环 | 计算失水率与露点差派生关系时陷入死循环 | 对 `feature_dag` 执行三色 DFS 拓扑检测并输出环路径 | `src/tea_wither_feats/tea_feat_vault/service.py` | `tests/test_tea_feat_vault.py::TestTeaFeatVault::test_cyclic_feature_dag_rejected` |
| 契约并发升版冲突 | 过期客户端覆盖已升版的失水率契约 | SQLite 事务内校验单调 `revision` 乐观锁，冲突返回 409 | `src/tea_wither_feats/tea_feat_vault/service.py` | `tests/test_tea_feat_vault.py::TestTeaFeatVault::test_stale_revision_conflict_rejected` |
| 高基准偏移与常数传感 | 温湿度常数或大偏置下传统方差公式溢出或除零 | 单趟中心化 Welford 归约并将 `eps` 置于 `sqrt(var + eps)` | `src/tea_wither_feats/dewpoint_welford_stat/service.py` | `tests/test_dewpoint_welford_stat.py::TestDewpointWelfordStat::test_large_offset_and_constant_series` |
| 未来做青成茶评分穿越 | 将做青结束后的审评得分混入萎凋阶段统计与标签 | 强校验 `event_ts <= cutoff_ts`，屏蔽未来审评标签与未来样本 | `src/tea_wither_feats/wither_stream_guard/service.py` | `tests/test_wither_stream_guard.py::TestWitherStreamGuard::test_future_cupping_score_never_leaks` |
| 空特征批或全断流样本 | 样本数为 0 或全无有效探头时漂移计算除零崩溃 | 显式定义空批次与零正例返回状态码并跳过除零分母 | `src/tea_wither_feats/tea_drift_eval/service.py` | `tests/test_tea_drift_eval.py::TestTeaDriftEval::test_empty_and_zero_positive_safe` |
| 探头尖峰漂移假高置信 | 损坏探头输出极端温湿度却被当成正常实时特征 | 按偏离 Z 分数与自由能门限标记异常并切换空间/品种基线兜底 | `src/tea_wither_feats/probe_outage_mux/service.py` | `tests/test_probe_outage_mux.py::TestProbeOutageMux::test_ood_probe_drift_triggers_fallback` |
| 单槽与拼批构帧漂移 | 同萎凋槽在单条和混拼请求下归一化特征值不一致 | 严格采用品种基线统计量单槽独立转换，禁止跨请求共享均值 | `src/tea_wither_feats/trough_batch_pack/service.py` | `tests/test_trough_batch_pack.py::TestTroughBatchPack::test_single_vs_mixed_batch_invariant` |
| 契约升版后旧缓存残留 | 更改失水率分箱或阈值后下游仍沿用旧契约缓存 | 更新 `config_hash` 并广播失效桥接、探头多路与审计缓存 | `src/tea_wither_feats/oolong_feat_audit/service.py` | `tests/test_end_to_end.py::TestTeaWitherE2E::test_contract_upgrade_invalidates_caches` |
| 夜间掉电后续跑露点汇总漂移 | 重启后重复归约或尾段漏算，使恢复值偏离连续参照 | 原子存档保存 Welford `(n,mean,m2)` 段态，按事件序号跳过已落盘槽段、窗口指纹幂等，段合并对齐单趟递推 | `src/tea_wither_feats/wither_recovery_journal/service.py` | `tests/test_wither_recovery_journal.py::TestCrashRecoveryAlignment` |

## 4. 核心一致性与工程不变式
- **版本单调与传播一致性**：`tea_feat_vault` 每次升版失水率契约或探头物理上下界都会递增 `revision` 并重算 `config_hash`；下游 `leaf_schema_bridge`、`probe_outage_mux` 与 `oolong_feat_audit` 读取时必须匹配最新 `config_hash`，否则自动丢弃旧缓存并重算。
- **时序严格性与批不变性**：修改 `cutoff_ts` 之后的未来做青审评或采样记录绝不改变任何历史萎凋槽特征帧输出；同批混合长度或不同数量槽位同时计算时，单槽特征向量的数值偏差保持在 `1e-6` 以内。
- **断点续跑对齐与存档原子性**：掉电恢复后的特征帧与不中断全程数值在 `1e-9` 容差内逐位对齐，分段 Welford 合并的露点汇总与单趟递推零偏差；存档经临时文件 + `fsync` + `os.replace` 原子落盘并带 SHA-256 自校验，已落盘槽段按事件序号整体跳过、尾段强制落盘，杜绝数据丢失与重复归约。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库实现，无外部消息队列、分布式特征库或传感器串口硬件驱动。
- 已知非目标范围：不包含摇青机机械转速 PID 控制及鲜叶图像叶缘红变视觉识别。
