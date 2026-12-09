# 木材干燥窑排程推荐特征兼容与传感断流兜底设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐（工业制造排程推荐特征工程）
- 工程定位：面向家具板材厂干燥窑排程推荐链路，提供 Point-in-Time 防穿越校验、多代树种契约转换、流式 Welford 心理干湿统计、三级探头离线兜底与乐观锁配置传播的纯标准库特征处理核心。
- 目标场景：干燥工艺排程工程师与线上推荐特征服务在树种切换、干燥规程升版以及窑区温湿/含水率探头断流场景下，持续生成无未来标签泄露、批结果不变且可溯源的特征帧。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `lumber_cut_guard` | Point-in-Time 未来传感器与开裂标签截断、衍生梯度 DAG 迭代环检 | `CLI assemble` / `POST /api/timber/features` | `src/timber_kiln_feats/lumber_cut_guard/` | `tests/test_lumber_cut_guard.py` |
| `wood_ver_bridge` | `v1 -> v2 -> v3` 树种特征契约桥接与 `config_hash` 缓存绑定 | `POST /api/timber/features` | `src/timber_kiln_feats/wood_ver_bridge/` | `tests/test_wood_ver_bridge.py` |
| `humidity_welford` | 干湿球温差与含水率流式 Welford 统计归约及零方差/空桶防护 | `POST /api/timber/features` | `src/timber_kiln_feats/humidity_welford/` | `tests/test_humidity_welford.py` |
| `sensor_out_mux` | 三级离线探头降级与 Helmholtz 热力学自由能 OOD 拒判 | `CLI degraded` / `POST /api/timber/features` | `src/timber_kiln_feats/sensor_out_mux/` | `tests/test_sensor_out_mux.py` |
| `kiln_frame_pack` | 含有效位置掩码的批不变排程特征帧打包 | `CLI assemble` / `POST /api/timber/features` | `src/timber_kiln_feats/kiln_frame_pack/` | `tests/test_kiln_frame_pack.py` |
| `wood_feat_vault` | SQLite WAL 乐观锁契约升版/回滚与 `config_hash` 传播失效 | `CLI upgrade` / `POST /api/timber/schema/upgrade` | `src/timber_kiln_feats/wood_feat_vault/` | `tests/test_wood_feat_vault.py` |
| `timber_feat_log` | 特征帧与断流兜底审计归档及原子 JSON 导出 | `CLI logs` / `GET /api/timber/logs` | `src/timber_kiln_feats/timber_feat_log/` | `tests/test_timber_feat_log.py` |
| `schedule_issuance` | 排程批次代际栅栏、HMAC 凭证签发、重试幂等、隔离区与当班交接清单 | `CLI issue/retry/handover/verify` / `POST /api/timber/schedule/*` | `src/timber_kiln_feats/schedule_issuance/` | `tests/test_schedule_issuance.py`、`tests/test_schedule_cli_http.py` |
| `kiln_frame_pack`（紧凑路径） | `array('d')` 列存与无矩阵流式摘要组帧，千窑峰值内存降 ≥30% 且与旧路径逐槽一致 | `CLI bench` / `qa_toolkit.benchmark_frame_memory` | `src/timber_kiln_feats/kiln_frame_pack/compact_packer.py` | `tests/test_kiln_frame_compact_memory.py` |
| `qa_toolkit` | `bench` 内存基准、`fuzz` 打乱/空槽奇偶对抗、`fault-replay` 超时重试与升版回滚回放 | `CLI bench/fuzz/fault-replay` | `src/timber_kiln_feats/qa_toolkit.py` | `tests/test_schedule_cli_http.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 排程时刻之后的传感/开裂标签混入 | 未来开裂率泄露进历史排程特征导致线上离线指标失真 | 统一转为 UTC 时间戳并执行严格截断，仅保留 `ts <= schedule_ts` 遥测与历史标签 | `src/timber_kiln_feats/lumber_cut_guard/temporal_dag_guard.py` | `tests/test_lumber_cut_guard.py::TestLumberCutGuard::test_future_crack_label_blocked` |
| 衍生特征依赖图出现环或自引用 | 递归拓扑排序栈溢出或死循环 | 显式迭代三色 DFS 栈检测自环与多跳环，输出完整环路与 `E_DAG_CYCLE` | `src/timber_kiln_feats/lumber_cut_guard/temporal_dag_guard.py` | `tests/test_lumber_cut_guard.py::TestLumberCutGuard::test_iterative_cycle_detection_deep_chain` |
| 大偏移温度序列或零方差特征归一 | `E[x^2]-E[x]^2` 负方差 `NaN` 或常数列除零崩溃 | 单趟 Welford 增量更新 `M2`，`eps` 置于 `sqrt(var + eps)` 内并显式返回空桶码 | `src/timber_kiln_feats/humidity_welford/psychro_welford.py` | `tests/test_humidity_welford.py::TestHumidityWelford::test_large_offset_cancellation_vs_naive` |
| 探头断流或物理不可能读数（湿球高于干球） | 错误传感值或未校准高置信读数误导排程温度 | 三级降级链结合 Helmholtz 自由能 OOD 检验与温度缩放置信度校准 | `src/timber_kiln_feats/sensor_out_mux/probe_fallback_engine.py` | `tests/test_sensor_out_mux.py::TestSensorOutMux::test_ood_impossible_psychrometric_rejected` |
| 混合区段数动态 Padding 拼批推理 | 补零槽位污染均值/池化结果致 `batch=1` 与大批量不一致 | 严格按样本 `valid_mask` 隔离池化并冻结推理期 Welford 统计量 | `src/timber_kiln_feats/kiln_frame_pack/batch_frame_packer.py` | `tests/test_kiln_frame_pack.py::TestKilnFramePack::test_batch_invariance_single_vs_dynamic` |
| 并发提交陈旧契约版本号或改参复用旧缓存 | 旧版覆盖当前配置或升级后命中陈旧桥接特征 | SQLite `BEGIN IMMEDIATE` 校验 `expected_version` 并通过 `config_hash` 广播失效 | `src/timber_kiln_feats/wood_feat_vault/contract_registry.py` | `tests/test_wood_feat_vault.py::TestWoodFeatVault::test_stale_version_rejected_optimistically` |
| 升版后并发回滚，作废参数算出的含水特征仍被排程使用或写入正式日志 | 错误代际特征污染当班排程与审计对账 | 结果绑定单调修订序+`config_hash`，签发前重读当前契约做栅栏；失配结果入 `schedule_quarantine`，不发凭证、不写 `kiln_feature_archive` | `src/timber_kiln_feats/schedule_issuance/issuance_service.py` | `tests/test_schedule_issuance.py::TestGenerationFenceAndHandover`、`CLI fault-replay` |
| 同批超时重试导致重复排程凭证/重复日志 | 凭证膨胀、对账困难、一窑多券 | 幂等键回放 + 凭证自然唯一键与确定性 ID（`INSERT OR IGNORE` 回查），仅新凭证写一条正式日志 | `src/timber_kiln_feats/schedule_issuance/credential_signer.py`、`issuance_store.py` | `tests/test_schedule_issuance.py::TestIssuanceIdempotency` |
| 千窑混批高峰期组帧内存冲高 | 进程 OOM、批处理超时 | 扁平 `array('d')` 列存与流式在线池化摘要，不落 Python 浮点矩阵；`bench` 量化 ≥30% 降幅 | `src/timber_kiln_feats/kiln_frame_pack/compact_packer.py` | `tests/test_kiln_frame_compact_memory.py::TestThousandKilnMemoryTarget` |

## 4. 核心一致性与工程不变式
- **时间因果不变式**：任意排程时间点 `schedule_ts` 之后发生的开裂标签或传感器采样被增删改时，排程特征帧输出保持逐位不变。
- **批不变性与配置传播一致性**：单样本（`batch=1`）与多窑区动态 Padding 拼批的有效槽位特征绝对差严格 `< 1e-9`；当 `wood_feat_vault` 变更 `contract_version` 或树种参数生成新的 `config_hash` 时，`wood_ver_bridge`、`sensor_out_mux` 与 `timber_feat_log` 缓存同步失效。
- **持久化与降级安全**：核心存储采用 SQLite WAL + 原子文件替换（`NamedTemporaryFile` + `os.replace`）；当导出路径不可写时返回结构化降级标记而不静默丢弃结果。
- **签发栅栏与重试幂等不变式**：只有 `(config_hash, schema_version)` 与当前契约一致的逐窑结果能获得 `TKF-CRED-*` 凭证并写入正式日志；同一 `(batch_id, kiln_id, input_fingerprint, contract_version, config_hash)` 作用域在任意次重试下只对应一张凭证；交接报告可由只追加流水完整重建，部分重试不改变已签发窑的凭证。
- **混批逐窑等价与内存目标**：树种排列、空槽/空窑与长短窑混合不改变任何逐窑结果（对单跑最大绝对差 `< 1e-9`）；千窑混批组帧紧凑/流式路径峰值内存相对旧嵌套路径下降 ≥ 30%。

## 5. 当前范围与运行边界
- 全工程仅依赖 Python 3.11 标准库，无需外部数据库、消息队列或网络权重下载，原生适配 M 系列 Mac (`linux/arm64`) 与离线容器。
- 非目标范围：不直接下发 PLC 硬件阀门控制指令，仅面向干燥排程推荐模型产出标准化、可审计的在线特征帧。
