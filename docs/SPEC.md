# 乌龙茶萎凋槽推荐特征引擎 数据契约与数值规格

## 1. 跨版本萎凋槽报文契约

### 1.1 v1 历史契约字段
- `trough_id`: 萎凋槽编号（如 `TRG-A01`）
- `room_id`: 萎凋室编号（如 `ROOM-EAST`）
- `cultivar`: 茶青品种（`tieguanyin` | `dahongpao` | `shuixian`）
- `event_ts`: 观测时间（ISO-8601）
- `temp_c`（槽温 °C）、`humidity_pct`（相对湿度 %）、`fan_mps`（风速 m/s）、`leaf_depth_cm`（摊叶厚度 cm）
- 可选：`initial_weight_kg`、`current_weight_kg`

### 1.2 v2 标准特征契约字段
桥接后统一映射为标准 6 维数值特征与分箱特征：
1. `trough_temp_c`
2. `rel_humidity_pct`
3. `airflow_mps`
4. `leaf_bed_cm`
5. `moisture_loss_rate`: 若报文未直报，按 `(initial_weight_kg - current_weight_kg) / initial_weight_kg` 计算，再若缺失则按同室邻槽/品种基线兜底
6. `dewpoint_spread_c`: Magnus 露点近似 $T_d = \frac{b \gamma}{a - \gamma}$，$\gamma = \frac{a T}{b + T} + \ln(RH / 100)$，露点差 $\Delta T_d = T - T_d$（$a = 17.27, b = 237.7$）

## 2. 防穿越时间截断与探头三级兜底

- **时间防穿越规则**：每条流事件均携带观测时刻 `event_ts` 与推理截断时刻 `cutoff_ts`。凡 `event_ts > cutoff_ts` 的后续采样或做青成茶审评标签（如 `post_ferment_score`、`cupping_aroma_label`）在特征构造阶段被严格隔离并标记 `FUTURE_LEAK_STRIPPED`。
- **三级探头兜底顺序**：
  - `L1_PRIMARY_LIVE`：主探头读数有限且位于物理上下界内，同时分布外偏离度未超 `probe_ood_z_limit`。
  - `L2_NEIGHBOR_INTERP`：主探头断流（`null`/`-999`/`NaN`）或漂移超限，取同一 `room_id` 下健康邻槽的实时均值插值。
  - `L3_CULTIVAR_BASELINE`：全室探头均断流时，回退至 `wither_seed.json` 对应茶青品种的历史基线均值并标注 `BASELINE_FALLBACK_USED`。

## 3. Welford 归一化与 PSI 漂移公式

### 3.1 单趟 Welford 归一化
$$\hat{x}_j = \frac{x_j - \mu_{\text{cultivar}, j}}{\sqrt{\max(\sigma^2_{\text{cultivar}, j}, 0.0) + \varepsilon}}, \quad \varepsilon = 10^{-8}$$

### 3.2 群体稳定性指标（PSI）
对各分箱占比 $p_k$（基线）与 $q_k$（当前），用微小平滑项 $\eta = 10^{-6}$ 防除零：
$$\text{PSI} = \sum_{k} (\tilde{q}_k - \tilde{p}_k) \ln \frac{\tilde{q}_k}{\tilde{p}_k}$$

## 4. 诊断状态码表

| 状态码 | 所属模块 | 含义 |
|---|---|---|
| `CYCLIC_FEATURE_DAG` | `tea_feat_vault` | 特征依赖拓扑存在自引用或环路 |
| `FUTURE_LEAK_STRIPPED` | `wither_stream_guard` | 截断并剥离超过 `cutoff_ts` 的未来观测或审评标签 |
| `SCHEMA_V1_BRIDGED` | `leaf_schema_bridge` | 成功将 v1 报文升版桥接至当前契约并完成分箱 |
| `ZERO_VARIANCE_PROTECTED` | `dewpoint_welford_stat` | 特征方差为零，触发 `eps` 保护保持零中心稳定 |
| `OOD_PROBE_ALERT` | `probe_outage_mux` | 探头读数出现分布外尖峰漂移，触发降级兜底 |
| `L2_NEIGHBOR_INTERP` | `probe_outage_mux` | 主探头失效，使用同萎凋室健康邻槽均值兜底 |
| `L3_CULTIVAR_BASELINE` | `probe_outage_mux` | 同室无健康探头，回退至茶青品种历史基线 |
| `EMPTY_EVAL_BATCH` | `tea_drift_eval` | 评测样本为空或全无正样本标签，安全返回约定码 |
