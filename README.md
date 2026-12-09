> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 木材干燥窑排程推荐特征兼容与传感断流兜底 (`timber_kiln_feats`)

面向家具板材厂干燥窑排程推荐系统的线上特征版本兼容、Point-in-Time 防标签穿越及温湿探头断流兜底引擎。全工程仅使用 Python 3.11 标准库实现（零第三方依赖），支持 CLI 命令行、标准库 HTTP JSON 服务及 Docker Compose 离线一键部署。

## 核心能力

- **Point-in-Time 防穿越与梯度 DAG 环检 (`lumber_cut_guard`)**：严格按排程基准时刻截断窑内传感器读数与烘干后开裂率标签，拒绝未来事件进入特征向量；采用非递归迭代栈环检测校验衍生含水率梯度依赖图。
- **多代树种特征契约桥接 (`wood_ver_bridge`)**：支持 `v1`（芯表含水率与干湿球温度）→ `v2`（平衡含水率 EMC 与厚度水分梯度）→ `v3`（树种-板厚干燥应力曲线）三代双向/升版兼容转换，并绑定 `config_hash` 缓存失效。
- **流式心理干湿与含水率 Welford 归一 (`humidity_welford`)**：单趟 Welford 在线均值/方差归约与 Chan 批合并，规避大常数偏移抵消误差，提供零方差、空批与全负样本桶除零保护。
- **三级探头断流兜底与热力学 OOD 拒判 (`sensor_out_mux`)**：按 `live_probe -> chamber_peer_probe -> timber_species_baseline` 三级自动降级；基于 Helmholtz 自由能偏差与温度缩放校准拦截物理不可能的异常窑况日志。
- **批不变排程特征帧打包 (`kiln_frame_pack`)**：以显式有效位置掩码隔离多窑区动态 Padding 批次，保证 `batch=1` 与混合长短动态拼批在有效槽位上的输出误差 `< 1e-9`；另提供 `array('d')` 紧凑列存帧与无矩阵流式摘要两条低内存组帧路径，千窑混批组帧峰值内存较旧嵌套元组路径下降 ≥ 30%（实测流式摘要约 58%、紧凑列存约 44%，逐槽差为 0）。
- **排程结果代际栅栏与凭证签发 (`schedule_issuance`)**：每个逐窑结果绑定计算时的单调契约修订序与 `config_hash`；签发前重读当前契约代际，升版后又回滚所产生的作废参数特征一律隔离进 `schedule_quarantine`，不签发凭证、不写正式归档日志。HMAC-SHA256 签名的 `TKF-CRED-*` 凭证以稳定作用域生成确定性 ID，同批超时重试（同 `Idempotency-Key` 或同自然键）复用既有凭证，绝不新增凭证或重复写正式日志；支持按窑部分重试与整批交接清单（manifest hash + 凭证收据 JSON）。
- **乐观锁契约库与哈希广播失效 (`wood_feat_vault`)**：基于 SQLite WAL (`BEGIN IMMEDIATE`) 实现单调版本号乐观锁升级与回滚，变更 `config_hash` 后同步失效下游特征桥接、兜底基线与审计归档缓存。
- **特征帧与断流审计归档 (`timber_feat_log`)**：记录每次推理的 `config_hash`、兜底层级计数、OOD 拒判统计与原子化 JSON 导出（含只读路径回退）。

## 快速开始

### 1. 运行全量单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 子命令

```bash
# 运行标准正常窑况与三代契约演示
PYTHONPATH=src python3 -m timber_kiln_feats.cli demo

# 运行含未来标签穿越诱饵、探头离线与物理异常读数的退化场景演示
PYTHONPATH=src python3 -m timber_kiln_feats.cli degraded

# 组装指定样本批次特征帧
PYTHONPATH=src python3 -m timber_kiln_feats.cli assemble --input sample_data/kiln_chamber_telemetry.json

# 升级或回滚树种特征契约版本（需匹配 expected_version）
PYTHONPATH=src python3 -m timber_kiln_feats.cli upgrade --target-version 3 --expected-version 1
PYTHONPATH=src python3 -m timber_kiln_feats.cli rollback --target-version 2 --expected-version 3

# 查看与导出审计日志
PYTHONPATH=src python3 -m timber_kiln_feats.cli logs --limit 10

# 当班排程：计算 + 代际栅栏 + 签发凭证（同 --idempotency-key 重试直接回放）
PYTHONPATH=src python3 -m timber_kiln_feats.cli issue \
  --input sample_data/probe_dropout_scenarios.json \
  --batch-id SHIFT-20261209-DAY --idempotency-key IDEM-SHIFT-0001 --shift-id day \
  --export-credentials /tmp/credentials_SHIFT-20261209-DAY.json

# 交接清单：哪些窑已签发/复用、哪些被作废隔离，连同凭证一并对账
PYTHONPATH=src python3 -m timber_kiln_feats.cli handover --batch-id SHIFT-20261209-DAY

# 只重算未签发或被隔离的窑（或用 --kiln-id 指定），已签发凭证保持不变
PYTHONPATH=src python3 -m timber_kiln_feats.cli retry --batch-id SHIFT-20261209-DAY
PYTHONPATH=src python3 -m timber_kiln_feats.cli retry --batch-id SHIFT-20261209-DAY --kiln-id KILN-BEECH-DEGRADED

# 校验凭证签名
PYTHONPATH=src python3 -m timber_kiln_feats.cli verify --token-file /tmp/token.txt

# 千窑混批组帧内存/奇偶基准（退出码非 0 表示未达降 30% 或奇偶越界）
PYTHONPATH=src python3 -m timber_kiln_feats.cli bench --kilns 1000

# 打乱树种顺序 / 空槽 / 长短窑的逐窑单跑一致性 fuzz
PYTHONPATH=src python3 -m timber_kiln_feats.cli fuzz --trials 40 --engine-trials 4

# 超时重试幂等 + 并发升版后回滚栅栏 + 部分交接的对抗回放（22 项检查）
PYTHONPATH=src python3 -m timber_kiln_feats.cli fault-replay

# 直接以 CLI 启动 HTTP 服务（等价于 python3 -m timber_kiln_feats.server）
PYTHONPATH=src python3 -m timber_kiln_feats.cli run --host 127.0.0.1 --port 19219
```

### 3. 启动 HTTP 服务与 Docker Compose

```bash
# 本地直接启动（默认监听 0.0.0.0:8000，可通过 TKF_PORT 覆盖）
PYTHONPATH=src TKF_PORT=19219 TKF_DB_PATH=/tmp/tkf_local.sqlite3 python3 -m timber_kiln_feats.server

# Docker Compose 一键启动（宿主机映射 19219 -> 容器 8000）
docker compose up --build -d
curl -s http://127.0.0.1:19219/healthz
curl -s http://127.0.0.1:19219/routes
```

## HTTP 接口一览

| 方法与路径 | 说明 |
|---|---|
| `GET /healthz` | 服务健康状态、当前契约版本与 `config_hash` |
| `GET /routes` | 全部可用端点清单与环境变量说明 |
| `POST /api/timber/features` | 接收干燥窑多窑区采样与调度时间，输出防穿越且带基线兜底的打包特征帧 |
| `POST /api/timber/schema/upgrade` | 乐观锁升级树种特征契约版本并广播失效下游缓存 |
| `POST /api/timber/schema/rollback` | 乐观锁回滚至历史稳定契约版本并重算 `config_hash` |
| `GET /api/timber/logs` | 查询最近审计归档记录并支持原子快照导出 |
| `POST /api/timber/schedule/issue` | 排程批次：逐窑计算后做代际栅栏，仅对当前参数结果签发 HMAC 凭证；支持 `Idempotency-Key` 头幂等重试（回放带 `X-TKF-Replayed: 1`） |
| `POST /api/timber/schedule/retry` | 当班交接部分重试：`{batch_id, kiln_ids?}`，只重算缺失/隔离窑，已签发凭证复用 |
| `GET /api/timber/schedule/report?batch_id=` | 重建整批逐窑签发决策、凭证与 manifest 哈希，供交接对账 |
| `POST /api/timber/schedule/verify` | 校验 `{token}` 排程凭证的 HMAC 签名与作用域绑定 |

## 排程签发、重试与交接对账 (`schedule_issuance`)

- **逐窑批不变**：排程批次内每个窑的 PIT 截断、同窑 peer 兜底、契约桥接与 Welford 归一均按窑隔离；混算长短窑、打乱树种顺序或追加空槽/空窑时，逐窑含水特征与该窑单跑严格一致（`cli fuzz` 与 `tests/test_schedule_issuance.py`、`tests/test_kiln_frame_compact_memory.py` 覆盖，实测最大差为 `0.0`）。
- **代际栅栏**：结果在计算时绑定 `(contract_version 单调修订序, config_hash, schema_version)`；签发时重读库内当前契约。若批次计算于升版参数、随后并发回滚，旧 `config_hash` 的含水特征判定为 `E_STALE_CONFIG_GENERATION`，写入 `schedule_quarantine` 与逐窑流水，但**不产生凭证、不写入 `kiln_feature_archive` 正式日志**。
- **重试不新增凭证**：凭证 ID 由 `(batch_id, kiln_id, input_fingerprint, feature_digest, contract_version, config_hash)` 稳定作用域的 SHA-256 派生；台账对该自然键建唯一约束。同批超时重试携带相同 `Idempotency-Key` 时直接回放原报告；无 key 的重复提交命中自然键复用既有凭证（决策记为 `REUSED`），凭证表与正式日志均不重复增长。签名密钥取 `TKF_SIGNING_KEY`，否则在数据库旁生成 `0600` 权限的 `.tkf_signing_key`。
- **系统决定可签发范围**：`GET /api/timber/schedule/report` 与 `cli handover` 基于只追加的 `schedule_kiln_ledger` 重建全批口径，逐窑给出 `ISSUED / REUSED / STALE_CONFIG_GENERATION / FAILED_RETRYABLE` 及凭证；交接时只需 `retry` 未签发或被隔离的窑（可指定 `--kiln-id`），已签发窑的凭证保持不变，避免整批重来导致对账困难。
- **内存目标**：`cli bench --kilns 1000` 对比旧嵌套元组组帧与 `array('d')` 紧凑列存 / 流式摘要两条路径的 `tracemalloc` 峰值，要求两条新路径峰值降幅均 ≥ 30% 且有效槽位最大差 `< 1e-9`；不达标时命令以结构化错误 `E_BENCH_TARGET_UNMET` 非零退出。
