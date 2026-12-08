> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# fertigation_feats · 温室水肥配比推荐特征升版兼容与探头兜底服务

基于 Python 3.11 纯标准库构建的温室水肥滴灌在线特征装配与配方契约治理系统。面向温室农艺师实时 EC/pH 传感器流、跨代水肥契约演进与探头断流工况，输出防未来采收产量穿越、带大棚分区基线兜底且严格批不变的施肥特征帧。

## 核心能力

- **时序防穿越与特征图判环**：归一化 UTC 时间戳并截断 `event_ts > decision_ts` 的未来遥测与采收产量标签；通过非递归 Tarjan 强连通分量检测拒绝衍生养分比例有向图中的自环与依赖环。
- **跨代水肥契约桥接 (`v1 -> v2 -> v3`)**：将 `v1` 原始 EC/pH 读数、`v2` 作物生长期半开区间 `[low, high)` 渗透压分箱与 `v3` NPK/Ca-Mg 离子平衡比例统一投影至目标契约版本，并采用 `Decimal` 最大余额法保证 N:P:K 份额和恒等于 `1.0000`。
- **单趟 Welford 稳健归一与空流防护**：针对大常数偏移、探头卡死零方差与空流/全负样本桶场景提供无灾难性抵消、无除零崩溃的标准化与安全告警统计。
- **三级探头断流兜底与 Helmholtz OOD 拒识**：结合温度缩放概率校准与 Helmholtz 自由能 + 物理边界能量门限拦截异常脉冲，按 `live_probe -> greenhouse_zone_median -> crop_stage_baseline` 三级链路自动兜底。
- **批不变特征帧打包与版本传播**：掩码隔离动态填充位，保证单条推理与混合长度拼批推理完全一致；SQLite WAL `BEGIN IMMEDIATE` 乐观锁保护升版/回滚，并联动 `config_hash` 广播失效下游缓存。
- **断点续跑、幂等入账与口径裁定 (`batch_resume`)**：万条读数按片 Welford 检查点持久化，中断后新进程从连续可用前缀恢复，方差/施肥分/帧摘要与同版整批逐位一致；`idempotency_key` + 批次台账保证回包前断线重试同一批只入账一次；续跑遇配方回滚时由裁定器按 `config_hash` 逐段判定 `USABLE/STALE_CALIBER/MISSING_OR_CORRUPT`，支持 `pinned`（钉扎原口径补齐）与 `active`（作废旧段按新口径重算）两种模式，特征帧绝不混用两套口径；分片落盘后释放内容缓存，万条续跑 `tracemalloc` 峰值较整批重算降低 ≥30%（实测 63%~76%）。

## 目录结构

```text
configs/                    策略配置与温室分区基线 (JSON)
docs/                       工程设计文档 (DESIGN.md) 与规格契约 (SPEC.md)
sample_data/                正常流量、退化突发故障与契约修订样例
src/fertigation_feats/
  core/                     SQLite WAL 持久化、乐观锁、原子导出与哈希缓存注册表
  drip_event_guard/         点时间防穿越截断与非递归 Tarjan 环检测
  ec_schema_bridge/         v1/v2/v3 跨代契约桥接与离子份额守恒分配
  soil_welford_norm/        单趟 Welford 标准化与零方差/空桶防护
  probe_drop_mux/           温度校准、Helmholtz 能量 OOD 拒识与三级兜底
  fert_batch_frame/         批不变变长序列掩码打包器
  fert_contract_hub/        契约升版/回滚乐观锁与 config_hash 传播
  fert_feat_audit/          配置指纹绑定审计归档与原子 JSON 导出
  batch_resume/             分片检查点续跑、幂等批次台账、口径裁定与内存基准/故障重放
  cli.py                    CLI 入口 (demo / degraded / assemble|run / resume / bench / fault-replay|fuzz / upgrade / rollback / audit)
  server.py                 标准库 ThreadingHTTPServer HTTP API 服务
tests/                      8 个独立模块单元测试 + 端到端链路测试
```

## 快速运行与验证

### 1. 运行标准库测试套件

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 子命令

```bash
# 运行正常温室滴灌特征装配示例
PYTHONPATH=src python3 -m fertigation_feats.cli demo

# 运行含未来产量穿越、探头断流与物理异常脉冲的退化链路示例
PYTHONPATH=src python3 -m fertigation_feats.cli degraded

# 升版水肥契约至 v3（带乐观锁版本号校验）
PYTHONPATH=src python3 -m fertigation_feats.cli upgrade --expected-version 1 --target-version v3 --note "Enable NPK antagonism"

# 回滚水肥契约
PYTHONPATH=src python3 -m fertigation_feats.cli rollback --expected-version 2 --rollback-to-version 1 --note "Revert to v1 baseline"

# 查询并原子导出审计台账
PYTHONPATH=src python3 -m fertigation_feats.cli audit --limit 20 --export-path /tmp/fert_audit.json

# 断点续跑：同一幂等键重试只入账一次；--fail-after-segments 模拟中断
PYTHONPATH=src python3 -m fertigation_feats.cli resume \
  --input sample_data/greenhouse_drip_telemetry.json \
  --idempotency-key batch-demo-001 --batch-id batch-demo-001 \
  --chunk-size 64 --caliber-mode pinned

# 万条读数续跑峰值内存对比（要求 resume 峰值较整批重算低 >=30%）
PYTHONPATH=src python3 -m fertigation_feats.cli bench --readings 10000 --chunk-size 250

# 对抗验证：断线重试幂等 + 配方回滚 pinned/active 双口径裁定（fuzz 为别名）
PYTHONPATH=src python3 -m fertigation_feats.cli fault-replay --readings 2000 --chunk-size 200
```

### 3. 启动 HTTP 服务与 Docker Compose

```bash
PYTHONPATH=src FGF_HOST=127.0.0.1 FGF_PORT=8000 python3 -m fertigation_feats.server
# 或使用 Docker Compose (宿主机端口 19218 -> 容器 8000)
docker compose up --build -d
curl -s http://127.0.0.1:19218/healthz
```

## HTTP API 路由

- `GET /healthz`：健康检查与当前生效契约版本、`config_hash`
- `GET /routes`：服务路由清单
- `POST /api/fert/features`：执行全链路特征装配（正常与退化样本走同一代码路径；负载携带 `idempotency_key`/`batch_id` 时自动走可续跑幂等路径）
- `POST /api/fert/batches/resume`：分片检查点续跑/重试，返回完整特征帧、分段裁定与入账回执
- `GET /api/fert/batches/{batch_id}`：批次台账、分段检查点与当前口径裁定
- `POST /api/fert/batches/{batch_id}/adjudicate`：按 `pinned`/`active` 口径裁定哪些分段仍可用
- `POST /api/fert/contract/upgrade`：带乐观锁的契约升版与缓存失效传播
- `POST /api/fert/contract/rollback`：带乐观锁的契约回滚与缓存失效传播
- `GET /api/fert/audit`：按条件检索审计归档与缓存失效事件
