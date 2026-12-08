# 萎凋槽断点续跑与高频存档恢复设计

## 1. 问题背景与目标

夜间萎凋槽掉电后，进程重启需要断点续跑。若恢复逻辑与连续跑不是同一套确定性
构帧，露点 Welford 汇总就会偏离连续参照值；若存档粒度过粗，故障追算跨度太长会
耽误清晨做青；若存档过密，又会因频繁落盘拖慢日常装帧尾时延。本子系统在既有
8 阶段特征 DAG 之上新增 `wither_recovery_journal`，满足四条硬约束：

1. **特征帧对齐**：崩溃恢复后的特征帧与不中断全程数值在 `1e-9` 容差内逐位对齐。
2. **无数据丢失、不漏尾段**：已落盘槽段原样保留，尾段茶青全部计入，未来诱饵不泄露。
3. **单核时间预算**：恢复墙钟耗时不超过预算（缺省 3.0s），最坏追算跨度等于一个存档窗口。
4. **内存预算恒定**：归约态规模为 `品种数 × 6 维` 常量，指纹窗口恒不超过存档间隔，
   峰值内存不随总事件数膨胀（缺省预算 64MB）。

## 2. 模块组成

| 组件 | 文件 | 职责 |
|---|---|---|
| 存档契约 | `wither_recovery_journal/contracts.py` | `CheckpointDocument`、`SegmentArchiveEntry`、`FrameAlignmentVerdict`、`RecoveryRunReport` |
| 原子存档仓 | `wither_recovery_journal/checkpoint_store.py` | `tempfile + fsync + os.replace` 原子落盘、SHA-256 自校验、双版滚动保留、坏档回退 |
| 流式归约与恢复 | `wither_recovery_journal/service.py` | 事件级构帧、分段 Welford 归约、掉电重放、对齐核验、存档节奏权衡 |
| 合成遥测 | `wither_recovery_journal/synthetic_stream.py` | 确定性多槽多品种夜间流（含未来诱饵），供故障重放与压测 |
| 对齐单生成 | `scripts/generate_recovery_sheet.py` | 输出 Markdown + JSON 可复查对齐单 |

## 3. 关键不变式

### 3.1 构帧确定性：续跑与参照同源
每条通过 `cutoff_ts` 护栏的事件都独立经过
`护栏 -> 契约桥接 -> 三级探头兜底 -> 单槽打包`，与 `TeaWitherFeaturePipeline.build_feature_frames`
调用完全相同的服务实例与纯函数。因此同一事件在参照跑与续跑中产出的特征帧必然一致，
对齐单中的“单槽独立复算”再次验证该不变式（`trough_batch_pack` 的 batch invariance）。

### 3.2 分段 Welford 合并 == 单趟全程递推
已落盘槽段以 `(n, mean, m2)` 三元组保存，段间用并行 Welford 公式合并：

```
n   = n_a + n_b
μ   = μ_a + (μ_b - μ_a) · n_b / n
M2  = M2_a + M2_b + (μ_b - μ_a)^2 · n_a · n_b / n
```

合并与单趟递推只存在浮点舍入级差异；实测在 400 事件流上露点均值/方差/M2/标准差
的续跑偏差均为 `0.0`（见 `RECOVERY_ALIGNMENT_SHEET.md`）。归约输入取三级兜底后的
**物理读数**而非 z-score，保证露点汇总量纲可解释、不耦合品种基线。

### 3.3 存档原子性与坏档隔离
* 写入走临时文件、`flush + fsync`、`os.replace` 原子替换。掉电只可能留下上一版
  完整存档，不可能读到半写文件。
* 每个存档带规范化载荷的 SHA-256，读取时重算校验；校验失败抛 `CheckpointCorruptionError`，
  `load_latest` 自动隔离坏档并回退到更早的完整存档，`verify_newest` 则严格拒绝。
* 仅保留最近两版存档，控制存档目录占用与装帧尾时延。

### 3.4 幂等续跑：序号跳过 + 窗口指纹
恢复后通过两层机制杜绝重复归约：

* **事件序号跳过**：存档记录 `last_event_index`，序号不大于它的已落盘槽段整体跳过，
  不依赖无限增长的去重集合。
* **窗口指纹幂等**：存档仅保留最近一个窗口（≤ `event_interval` 条）的事件 SHA-256
  指纹，处理重放尾部中夹带的同窗口重复/乱序事件时按指纹跳过。

二者结合使内存占用恒定，且旧槽段绝不被二次归约。

### 3.5 尾段不丢
不足一个存档窗口的剩余事件在流结束时强制落盘尾存档；对齐单的 `tail_events_present`
核验最后一条合规事件的序号与指纹确实进入最终存档。

## 4. 存档节奏权衡

存档间隔 `event_interval` 是恢复跨度与落盘开销的唯一调节旋钮（400 事件、200 事件处掉电实测）：

| 间隔 | 落盘次数 | 最坏追算跨度 | 恢复墙钟(s) | 峰值内存(MB) | 露点偏差 |
|---|---|---|---|---|---|
| 1 | 400 | 1 | ~1.3 | ~2.1 | 0 |
| 8 | 50 | 8 | ~0.25 | ~2.1 | 0 |
| **32（缺省）** | **13** | **8** | **~0.17** | **~2.1** | **0** |
| 128 | 4 | 72 | ~0.15 | ~2.1 | 0 |

* 间隔 1 追算最短但落盘 400 次，装帧尾时延最高；间隔 128 落盘最少但一次掉电最多追算 72 条。
* 缺省取 **32**：落盘次数降到 1/30，而本场景实测追算跨度仍只有 8 条，恢复墙钟远低于
  3.0s 单核预算。`benchmark_cadence` 对各档实测后按“归一化追算跨度 + 归一化落盘次数”
  等权打分自动推荐。
* 内存峰值在各档基本恒定（~2MB），印证归约态与指纹窗口的常量规模设计。

## 5. 状态码与对齐单

* `RECOVERY_ALIGNED`：帧对齐、数量一致、尾段齐全、无丢失、露点对齐且时间/内存预算均满足。
* `RECOVERY_MISALIGNED`：任一硬约束失败，`notes` 显式列出失败项（露点偏离 / 尾段漏算 /
  时间超预算 / 内存超预算），退出码非 0，便于清晨值守与 CI 卡口。

对齐单（`docs/RECOVERY_ALIGNMENT_SHEET.md`）逐节给出总体结论、露点参照对比、节奏权衡表、
逐帧偏差明细与资源预算实测，机读版见 `docs/recovery_alignment_sheet.json`。

## 6. 使用方式

```bash
# 注入掉电并输出对齐单（半程掉电，每 2 条存档）
PYTHONPATH=src python3 -m tea_wither_feats.cli \
  --ckpt-dir /tmp/wither_ckpt fault-replay \
  probe_outage_and_leak.json --interval 2 --crash-at 2

# 多档存档节奏权衡
PYTHONPATH=src python3 -m tea_wither_feats.cli bench \
  probe_outage_and_leak.json --intervals 1 8 32 128

# 生成完整可复查对齐单文档
PYTHONPATH=src python3 scripts/generate_recovery_sheet.py --events 400 --crash-at 200
```

## 7. 范围边界

* 存档为本地文件系统原子文档，不引入外部消息队列或分布式存储，保持纯标准库零依赖。
* 跨契约 `config_hash` 的存档禁止续跑（抛错），契约升版后需从新存档窗口重新累计，
  避免把旧分箱口径混入新汇总。
* 模拟掉电 `SimulatedCrash` 仅用于测试与故障重放；真实进程被杀后由重启路径等价覆盖。
