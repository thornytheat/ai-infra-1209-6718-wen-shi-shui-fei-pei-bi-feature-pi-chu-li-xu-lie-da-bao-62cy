# 温室水肥配比推荐特征升版兼容与探头兜底 设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐（线上特征版本兼容与兜底）
- 工程定位：面向温室滴灌推荐与调控引擎的特征治理子系统，通过 SQLite WAL 持久化契约状态、传递规范化 `config_hash` 并在探头断流或跨代配置变更时保障特征帧精确一致。
- 目标场景：温室农艺师在多作物生长周期下执行实时 EC/pH 滴灌配方推荐，需防范历史采收标签时间穿越、规避探头异常脉冲污染，并支持多代水肥配方契约的平滑升版与回滚。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `drip_event_guard` | 点时间防穿越截断与衍生特征 DAG 判环 | `CLI assemble` / `POST /api/fert/features` | `src/fertigation_feats/drip_event_guard/temporal_dag_guard.py` | `tests/test_drip_event_guard.py` |
| `ec_schema_bridge` | `v1 -> v2 -> v3` 水肥特征跨代桥接与离子分配 | `POST /api/fert/features` | `src/fertigation_feats/ec_schema_bridge/ion_schema_adapter.py` | `tests/test_ec_schema_bridge.py` |
| `soil_welford_norm` | 单趟 Welford 基质参数标准化与空流安全评估 | `POST /api/fert/features` | `src/fertigation_feats/soil_welford_norm/substrate_welford.py` | `tests/test_soil_welford_norm.py` |
| `probe_drop_mux` | 温度校准、Helmholtz 能量 OOD 拦截与三级兜底 | `POST /api/fert/features` | `src/fertigation_feats/probe_drop_mux/zone_probe_fallback.py` | `tests/test_probe_drop_mux.py` |
| `fert_batch_frame` | 掩码隔离的批不变水肥特征帧打包 | `POST /api/fert/features` | `src/fertigation_feats/fert_batch_frame/invariant_packer.py` | `tests/test_fert_batch_frame.py` |
| `fert_contract_hub` | SQLite WAL 乐观锁升版回滚与哈希失效传播 | `CLI upgrade/rollback` / `POST /api/fert/contract/*` | `src/fertigation_feats/fert_contract_hub/version_ledger.py` | `tests/test_fert_contract_hub.py` |
| `fert_feat_audit` | 配置指纹绑定审计归档与原子 JSON 导出 | `CLI audit` / `GET /api/fert/audit` | `src/fertigation_feats/fert_feat_audit/audit_archiver.py` | `tests/test_fert_feat_audit.py` |
| `batch_resume` | 分片 Welford 检查点续跑、幂等批次台账、回滚口径裁定与内存基准/故障重放 | `CLI resume/bench/fault-replay` / `POST /api/fert/batches/resume` | `src/fertigation_feats/batch_resume/resume_service.py`、`adjudicator.py` | `tests/test_batch_resume.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 衍生养分比例特征含依赖环或自引用 | 递归拓扑排序爆栈或死循环 | 使用非递归迭代 Tarjan SCC 检测环路与自环并输出精确环路径 | `src/fertigation_feats/drip_event_guard/temporal_dag_guard.py` | `tests/test_drip_event_guard.py::TestDripEventGuard::test_cyclic_feature_dag_rejected_iteratively` |
| 并发升版/回滚时的陈旧版本号提交 | 后到达请求静默覆盖新契约版本 | SQLite `BEGIN IMMEDIATE` 事务内校验 `expected_version` 与库内当前版本一致 | `src/fertigation_feats/core/fert_wal_store.py` | `tests/test_fert_contract_hub.py::TestFertContractHub::test_stale_version_commit_rejected` |
| 高偏移基质序列与 stuck 探头零方差 | `E[x^2]-E[x]^2` 灾难性抵消或 `std=0` 除零 | 单趟 Welford 在线更新 `mean`/`M2` 并把 `eps` 置于 `sqrt(var + eps)` 内部 | `src/fertigation_feats/soil_welford_norm/substrate_welford.py` | `tests/test_soil_welford_norm.py::TestSoilWelfordNorm::test_large_offset_cancellation_and_zero_variance` |
| 历史遥测混入未来采收产量标签或 `event_ts > decision_ts` | 推荐特征泄露未来采收结局导致线上失真 | 统一转换 UTC 后严格按 `event_ts <= decision_ts` 截断并剥离采收结果字段 | `src/fertigation_feats/drip_event_guard/temporal_dag_guard.py` | `tests/test_drip_event_guard.py::TestDripEventGuard::test_future_events_and_yield_labels_truncated` |
| 大棚全部探头断流或评价样本全负桶 | 分母为零触发 `ZeroDivisionError` 或指标虚高 | 显式区分 `NO_LIVE_PROBES` / `EMPTY_POSITIVE_BUCKET` 状态，安全返回 `0.0` | `src/fertigation_feats/soil_welford_norm/substrate_welford.py` | `tests/test_soil_welford_norm.py::TestSoilWelfordNorm::test_empty_stream_and_empty_positive_bucket_safe` |
| 探头短路输出超物理范围脉冲与高置信噪声 | 未校准 Logits 放行错误读数进入推荐帧 | 温度缩放校准 + Helmholtz 自由能叠加物理边界能量惩罚触发三级兜底 | `src/fertigation_feats/probe_drop_mux/zone_probe_fallback.py` | `tests/test_probe_drop_mux.py::TestProbeDropMux::test_ood_sensor_burst_triggers_fallback` |
| 混合长度温室床位拼批导致特征漂移 | 填充位或跨样本均值污染单条温室特征输出 | 锁定单样本统计量并在池化层严格乘以 `attention_mask` 后按有效步数归一化 | `src/fertigation_feats/fert_batch_frame/invariant_packer.py` | `tests/test_fert_batch_frame.py::TestFertBatchFrame::test_batch_invariance_single_vs_padded_batch` |
| 契约升版或回滚后下游仍复用旧规则缓存 | 特征分箱与 OOD 门限与当前契约脱节 | 规范化计算 `config_hash` 并经由注册表联动失效 `ec_schema_bridge`、`probe_drop_mux`、`fert_feat_audit` | `src/fertigation_feats/fert_contract_hub/version_ledger.py` | `tests/test_fert_contract_hub.py::TestFertContractHub::test_config_hash_invalidation_propagates` |
| 万条读数装配中途断线/进程重启 | 全批重算错过滴灌窗口；已算结果可能绑定作废配方；重试导致同一批重复入账 | 分片持久化累计 Welford 状态与紧凑特征行检查点；`idempotency_key` 唯一台账 + 单事务审计入账；裁定器按 `config_hash` 逐段判定可复用前缀，`pinned`/`active` 两模式保证帧内单一口径；分片落盘后清空内容缓存 | `src/fertigation_feats/batch_resume/resume_service.py`、`adjudicator.py` | `tests/test_batch_resume.py::TestResumeEquivalenceAndIdempotency` / `TestRollbackAdjudicationScenarios` / `TestMemoryClaim` |

## 4. 核心一致性与工程不变式
- **版本单调与传播一致性**：SQLite WAL 内 `version_num` 严格单调递增，每次升版或回滚均生成新的 SHA-256 `config_hash` 并同步刷新 3 个下游模块缓存世代。
- **批不变与确定性重放**：任意温室床位在 `batch=1` 独立装配与混合长短 `batch=N` 动态填充装配下，有效时间步特征向量与池化向量差值 `< 1e-9`。
- **防穿越与原子落盘**：在决策时刻 `decision_ts` 之后追加或篡改未来数据不改变当前特征输出；审计导出通过同目录临时文件 + `os.replace` 保证原子性。
- **续跑等价与 exactly-once 入账**：同一 `config_hash` 口径下，分片中断后续跑的 EC 方差、施肥紧迫分、池化向量与帧摘要与同版整批逐位一致；同一 `idempotency_key` 的任意次重试只产生一条审计记录并回放同一完整帧。
- **口径单一性与内存边界**：续跑帧的全部贡献分段共享同一 `config_hash`，回滚后旧口径分段必须被判废重算或整批钉扎原口径；万条读数流式续跑的 `tracemalloc` 峰值不超过整批物化重算的 70%。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库离线自足运行，不依赖第三方机器学习包或外部权重服务。
- 当前版本覆盖结构化温室滴灌传感器特征装配与版本治理，不包含硬件 PLC 阀门闭路控制指令下发。
