# fertigation_feats 数据契约与算法规格 (SPEC)

## 1. 输入与输出数据结构契约

### 1.1 遥测事件 (`DripEventRaw` / `GuardedDripEvent`)
| 字段 | 类型 | 单位 / 约束 | 说明 |
|---|---|---|---|
| `event_id` | `str` | 非空唯一标识 | 单次滴灌采样编号 |
| `event_ts` | `str` | ISO-8601 (`Z` 或显式时区偏移) | 统一归一化为 UTC 秒级时间戳 |
| `ec_ms_cm` | `float \| None` | `mS/cm`，常规 `[0.15, 6.80]` | 基质电导率 |
| `ph` | `float \| None` | 无量纲，常规 `[4.20, 8.20]` | 基质酸碱度 |
| `substrate_temp_c` | `float \| None` | `°C`，常规 `[5.0, 42.0]` | 基质温度 |
| `moisture_kpa` | `float \| None` | `kPa`，常规 `[2.0, 95.0]` | 基质水分张力 |
| `nitrate_meq_l` / `phosphate_meq_l` / `potassium_meq_l` | `float \| None` | `meq/L` | 氮磷钾当量浓度（`v3` 使用） |
| `calcium_meq_l` / `magnesium_meq_l` | `float \| None` | `meq/L` | 钙镁当量浓度（`v3` 拮抗指数） |
| `probe_logits` | `tuple[float, ...]` | 长度 2 `(ok_logit, fault_logit)` | 探头健康度原始 Logits |
| `probe_online` | `bool` | 默认 `true` | 探头硬件在线标志 |

### 1.2 打包特征帧 (`PackedBenchFrame`)
- 特征维数 `D = 9`：`(ec_z, ph_drift_z, temp_z, moisture_z, osmotic_mpa, ca_mg_k_antagonism, n_share, p_share, k_share)`。
- 序列矩阵形状 `(padded_steps, 9)`，`attention_mask` 形状 `(padded_steps,)`，取值为 `1`（有效步）或 `0`（填充位）。
- 填充位严格清零为 `0.0`，池化向量 `pooled_vector[d] = sum_t (matrix[t][d] * mask[t]) / max(1, sum_t mask[t])`。

## 2. 跨代契约与核心数学公式

### 2.1 点时间防穿越截断与区间规则
- 所有时间点先归一到 UTC；凡满足 `event_ts_utc > decision_ts_utc` 的事件直接截断进入 `truncated_future_ids`。
- 对于存留事件中携带的 `harvest_yield_kg_m2`、`brix_grade`、`blossom_rot_rate`、`post_harvest_grade`、`fruit_weight_g` 未来结局标签，全部剥离并计入 `stripped_future_label_count`。
- `v2/v3` 渗透压 EC 分箱严格采用半开区间 `[low_inclusive, high_exclusive)` 判定，确保相邻分箱边界不重不漏。

### 2.2 离子份额守恒 (`v3`)
- 将 `N, P, K` 当量浓度转为 `Decimal` 并按比例放大至 `10000` 个基点，先向下取整再按余数降序执行最大余额分配，保证 `N + P + K == 1.0000` 严格成立。
- 拮抗比：`ca_mg_k_antagonism = K / max(0.05, Ca + Mg)`。

### 2.3 单趟 Welford 在线归一
- 对单床位有效序列单趟维护 `count`、`mean`、`M2`：
  - `delta = x - mean`
  - `mean = mean + delta / count`
  - `delta2 = x - mean`
  - `M2 = M2 + delta * delta2`
  - `var = max(0.0, M2 / count)`，`std_safe = sqrt(var + eps)`（默认 `eps = 1e-8`）。
- 常数序列 (`var <= 1e-15`) 与空流 (`count == 0`) 标准化值安全置 `0.0`，禁止除零。

### 2.4 温度缩放校准与 Helmholtz 自由能 OOD 门限
- 校准概率：`p = softmax(logits / T)`（先减去 `max(logits / T)` 防指数溢出）。
- Helmholtz 自由能：`E_helmholtz = -T * logsumexp(logits / T)`。
- 物理越界惩罚：`E_phys` 在读数缺失或超出 `physical_bounds` 时线性累加越界幅度；`total_energy = E_helmholtz + E_phys`。
- 当探头离线或 `total_energy > ood_energy_threshold` 或 `p_ok < min_reliability_prob` 时，按 `live_probe -> greenhouse_zone_median -> crop_stage_baseline` 三级链路兜底。

## 3. 版本状态与缓存失效传播规则
- 契约状态表 `fert_contract_state` 由 `SQLite WAL` 管理，升版与回滚均在 `BEGIN IMMEDIATE` 内比对 `expected_version == version_num`，不一致则抛出 `FGF_STALE_CONTRACT_VERSION`。
- 规则对象按键排序序列化后计算 SHA-256 得到 `config_hash`；契约变动后通过 `ConfigCacheRegistry.propagate_hash` 同步清理 `ec_schema_bridge`、`probe_drop_mux` 与 `fert_feat_audit` 的旧指纹缓存，并持久化至 `fert_invalidation_log`。

## 4. 数值容限与错误码表
- **批不变容限**：同一床位在 `batch=1` 与混合填充 `batch=N` 下 `pooled_vector` 最大绝对误差 `< 1e-9`。
- **主要错误码**：
  - `FGF_FEATURE_DAG_CYCLE`：衍生特征有向图存在环路或自引用。
  - `FGF_STALE_CONTRACT_VERSION`：乐观锁版本号过期。
  - `FGF_INVALID_VERSION_TRANSITION`：尝试通过升版接口向更低版本回退。
  - `FGF_STORAGE_READONLY`：持久化或原子导出目标路径不可写。
  - `FGF_INVALID_TIMESTAMP` / `FGF_EMPTY_BATCH` / `FGF_INVALID_JSON`：输入契约非法。
