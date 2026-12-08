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
  - `FGF_IDEMPOTENCY_CONFLICT`：同一 `idempotency_key` 被用于内容摘要不同的批次负载。
  - `FGF_BATCH_NOT_FOUND` / `FGF_BATCH_RESULT_MISSING`：续跑/查询的批次不存在或完成态结果产物缺失。
  - `FGF_VALIDATION_ERROR`：续跑分片大小、口径模式等参数非法。
  - 控制流信号 `FGF_BATCH_INTERRUPTED`（`BatchInterrupted`）：故障注入或进程中断时抛出，已提交分段检查点持久化，台账保持 `RUNNING`。

## 5. 断点续跑、幂等入账与口径裁定契约 (`batch_resume`)

### 5.1 批次台账与幂等键
- 每个续跑批次以 `batch_id` 为主键、`idempotency_key` 为唯一键登记于 `fert_batch_ledger`；幂等键解析顺序为显式参数 → 负载 `idempotency_key`/`batch_id` → `request_id`。
- 台账记录批次启动时的契约钉扎口径 `(contract_id, pin_version_num, pin_schema_gen, pin_config_hash, pin_policy_json)`、投影目标版本 `target_version`、`chunk_size`、状态 `RUNNING/COMPLETED/FAILED`、尝试次数与中断次数。
- 相同幂等键的重试：若台账已 `COMPLETED`，直接回放原子结果产物 `<db 目录>/batch_results/<batch_id>.result.json`（或同实例内存缓存），响应 `resume.idempotent_replay=true`，**不再插入审计台账**；审计归档 `fert_audit_archive` 对同一 `request_id` 恰有一条记录（由 `complete_batch_with_audit` 在单个 `BEGIN IMMEDIATE` 事务内完成审计插入与台账置完成）。
- 同键不同负载摘要抛出 `FGF_IDEMPOTENCY_CONFLICT`；同进程同键由 per-key 锁串行化，跨进程由 SQLite 唯一约束 + `BEGIN IMMEDIATE` 保证不重复入账。

### 5.2 分段检查点与数值一致性
- 每个床位按 `chunk_size` 顺序分片；每片完成 guard → 三级探头兜底 → 跨代桥接后：
  - 以**同一条** `OnlineWelfordAccumulator` 跨片顺序更新，检查点保存该片之后的累计 `(count, mean, M2)`（JSON 浮点往返保持 IEEE 双精度位）；
  - 紧凑特征行（`BridgedSchemaRecord.to_feature_dict()`）、三级兜底计数、mux 计数与分段摘要 `segment_digest = SHA-256(元数据 + rows_json 的 SHA-256)` 持久化于 `fert_batch_segment`。
- 续跑时从“连续可用前缀”最后一个检查点恢复累计 Welford 状态，尾部按原顺序重放；最终用与单趟整批**完全相同**的 `z_score_for_channel` / `vector_from_feature_row` / `pack_bench_from_vectors` 数学路径装配。因此高基值（约 `3.82 mS/cm`）、小波动 EC 流的 `ec_ms_cm` 方差、`dosing_urgency_score`、`pooled_vector` 与 `frame_digest` 与同版整批逐位一致（测试以 `assertEqual` 锁定）。

### 5.3 口径裁定（配方回滚不混用两套口径）
- 裁定器 `adjudicate_segments` 对每个分段给出 `USABLE` / `STALE_CALIBER` / `MISSING_OR_CORRUPT`：
  - `config_hash` 等于最终帧口径且摘要校验通过、状态 `COMMITTED` → `USABLE`；
  - `config_hash` 不一致（升版/回滚）→ `STALE_CALIBER`（原因 `CONTRACT_CALIBER_DRIFTED` / `CONTRACT_HASH_MISMATCH`）；
  - 摘要不符或状态异常 → `MISSING_OR_CORRUPT`。
- 仅从段 0 开始的连续 `USABLE` 前缀可复用（Welford 累计链依赖顺序）；首个不可用段起全部重算。
- 两种口径模式：
  - `caliber_mode=pinned`（默认）：整批锁定启动时钉扎的 `config_hash` 与策略快照；回滚后仍按原口径补齐，帧与“回滚前同版整批”一致，响应标记 `contract_drifted_during_resume=true`；
  - `caliber_mode=active`：以裁定时刻当前生效契约 `config_hash` 为准，旧口径分段全部判废并重算，最终帧与“回滚后同版整批”一致。
- 不变式：最终帧 `packed_batch.config_hash` 等于全部贡献分段的 `config_hash`（`frame_caliber_homogeneous`），一个特征帧绝不混用两套配方口径。

### 5.4 内存边界与万条基准
- 续跑采用流式读取（JSONL/迭代器）+ 定长分片；每片检查点落盘后清空续跑服务专属的 `ConfigCacheRegistry` 内容缓存，最终帧行从 SQLite 分段表顺序流式读取，峰值内存复杂度为 `O(chunk_size + 输出帧)` 而非 `O(全量读数 + 全量中间对象)`。
- `python3 -m fertigation_feats.cli bench --readings 10000 --chunk-size 250` 以独立 `tracemalloc` 会话分别测量“整批物化重算”与“崩溃后新实例续跑”的峰值；验收阈值 `resume_peak <= 0.70 * full_peak`（峰值内存至少降低 30%），并同时校验方差/施肥分/帧摘要一致。当前实现实测降低约 63%（dict 负载形态）至 76%（JSONL 流式形态）。
- 对抗验证 `python3 -m fertigation_feats.cli fault-replay`（别名 `fuzz`）覆盖：崩溃后续跑、回包前同键重试仅入账一次、回滚下 pinned/active 双口径裁定与同版整批一致性，全部检查通过方返回退出码 0。
