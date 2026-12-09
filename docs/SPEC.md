# 木材干燥窑排程推荐特征契约与算法规格 (`SPEC`)

## 1. 数据契约与时序窗口定义

### 1.1 时间戳与 Point-in-Time 截断规则
- 所有输入时间戳（支持 `Z` 与 `+HH:MM` 偏移）统一归一化至 UTC Unix 秒（`float` / `int`）。
- 给定排程决策基准时间 `schedule_ts` 与回溯窗口 `lookback_sec`：
  - 有效历史传感窗口定义为半开区间 `[window_start, schedule_ts)`，其中 `window_start = schedule_ts - lookback_sec`。
  - 边界时刻 `ts == schedule_ts` 的传感器实时采样允许进入当前快照（`ts <= schedule_ts`），但 **任何 `ts > schedule_ts` 的传感读数及全部排程后开裂检验标签（`crack_label_ts > schedule_ts`）必须被强制隔离拦截** 并计入 `leakage_blocked_count`。

### 1.2 树种特征契约代际定义
| 版本号 | 契约代号 | 核心特征字段 | 物理单位与约束 |
|---|---|---|---|
| `v1` | `v1_core_moisture` | `dry_bulb_c`, `wet_bulb_c`, `core_mc_pct`, `shell_mc_pct` | 温度 `°C`，含水率 `%` (`[0, 200]`) |
| `v2` | `v2_emc_gradient` | 含 `v1` 全部字段 + `wet_bulb_depression_c`, `emc_pct`, `moisture_gradient_pct_per_mm` | 干湿球温差 `°C`，梯度 `%/mm` |
| `v3` | `v3_species_stress_curve` | 含 `v2` 全部字段 + `fiber_saturation_ratio`, `stress_index`, `target_mc_delta` | 无量纲应力指数与目标含水率差 `%` |

## 2. 核心数学与物理公式

### 2.1 干湿球平衡含水率 (EMC) 与厚度水分梯度
设干球温度为 $T_d$（`°C`）、湿球温度为 $T_w$（`°C`），板材厚度为 $h$（`mm`），干湿球温差 $\Delta T = T_d - T_w$：
- 饱和水汽压近似（Magnus 公式）：$e_s(T) = 0.61078 \exp\left(\frac{17.27 T}{T + 237.3}\right)$
- 实际水汽压（Psychrometric 方程）：$e_a = e_s(T_w) - 0.000662 \cdot 101.325 \cdot (T_d - T_w)$
- 相对湿度 $RH = \text{clamp}\left(\frac{e_a}{e_s(T_d)}, 0.01, 1.0\right)$
- 平衡含水率（Hailwood-Horrobin 公制单水合-多水合模型，温度为摄氏度 $T_d$）：
  $$W = 349 + 1.29 T_d + 0.0135 T_d^2,\quad K = 0.805 + 0.000736 T_d - 0.00000273 T_d^2$$
  $$K_1 = 6.27 - 0.00938 T_d - 0.000303 T_d^2,\quad K_2 = 1.91 + 0.0407 T_d - 0.000293 T_d^2$$
  $$EMC(\%) = \frac{1800}{W} \left(\frac{K \cdot RH}{1 - K \cdot RH} + \frac{K_1 K \cdot RH + 2 K_1 K_2 K^2 RH^2}{1 + K_1 K \cdot RH + K_1 K_2 K^2 RH^2}\right)$$
- 水分梯度：$\nabla M = \frac{M_{\text{core}} - M_{\text{shell}}}{\max(h, 1.0)}$
- 纤维饱和度比：$R_{\text{fsp}} = \frac{M_{\text{core}}}{M_{\text{fsp,species}}}$
- 干燥应力指数：$S_{\text{stress}} = \text{crack\_sensitivity} \cdot \frac{E_{\text{species}}}{10000} \cdot |\nabla M| \cdot \left(1 + \max(0, R_{\text{fsp}} - 0.5)\right)$

### 2.2 Welford 流式统计归约与 Chan 批合并
单趟增量更新：
$$\delta_n = x_n - \mu_{n-1},\quad \mu_n = \mu_{n-1} + \frac{\delta_n}{n},\quad \delta_n' = x_n - \mu_n,\quad M_{2,n} = M_{2,n-1} + \delta_n \delta_n'$$
样本方差（`ddof=0` 总体或 `ddof=1` 无偏）：$\sigma = \sqrt{\max(0, M_2 / n) + \varepsilon}$，其中 $\varepsilon = 10^{-6}$。
- 当 $n = 0$ 时返回显式空状态码 `EMPTY_PROBE_STREAM`，不发生 `0/0`。
- 当方差为 0（常数特征）时，$\frac{x - \mu}{\sqrt{0 + \varepsilon}}$ 受阈值保护或当 `std_raw == 0` 且 `x == mu` 时精确归零为 `0.0`。

### 2.3 三级探头兜底与 Helmholtz 热力学 OOD 检验
按优先级选择探头读数：
1. `live_probe`：本窑区在线探头，且 `0 <= schedule_ts - probe_ts <= max_live_probe_age_sec` 且通过 OOD 检验；
2. `chamber_peer_probe`：同干燥室邻近可用探头加权均值，且 `age <= max_peer_probe_age_sec` 且通过 OOD 检验；
3. `timber_species_baseline`：查 `kiln_species_catalog.json` 对应树种标准基准参数。

Helmholtz 自由能偏差评分 $E_{\text{ood}}$：
- 硬物理违例（`wet_bulb_c > dry_bulb_c`、`dry_bulb_c < -50`、`core_mc_pct < 0` 或 `core_mc_pct > 200`、非有限值 `NaN/Inf`）直接判定 $E_{\text{ood}} \ge 25.0$ 并置 `ood_rejected = True`。
- 连续热力学偏差：基于干球温度与温差相对于树种安全包络的标准化二次势能与干燥化学势残差之和；校准后置信度 $p = \sigma(-E_{\text{ood}} / \tau)$，超过门限 `ood_energy_threshold` 即拒判并触发降级。

### 2.4 批不变特征帧打包误差界
对于任意窑区数 $Z \le Z_{\max}$ 的样本，仅在 `valid_mask[z] == 1` 位置执行 Welford 归一化与加权池化，Padding 位置强制填 `0.0`。单样本推理（`batch=1`）与混合动态 Padding 批推理（`batch=N`）在全部有效槽位上的最大绝对误差满足：
$$\max |F_{\text{single}} - F_{\text{batched}}| < 10^{-9}$$

## 3. 版本乐观锁与 `config_hash` 传播
- `wood_feat_vault` 使用 SQLite `PRAGMA journal_mode=WAL` 与 `BEGIN IMMEDIATE` 事务检查 `expected_version == current_version`。
- 每次升级或回滚更新单调递增的事务修订序与契约版本后，按规范 JSON 序列化（`sort_keys=True`）计算 SHA-256 `config_hash`，并触发下游 `wood_ver_bridge`、`sensor_out_mux` 与 `timber_feat_log` 的缓存失效钩子。

## 4. 退化与错误原因码表
| 原因码 | 所属模块 | 含义与处理语义 |
|---|---|---|
| `E_FUTURE_LEAKAGE_BLOCKED` | `lumber_cut_guard` | 截断 `ts > schedule_ts` 的传感器读数或未来开裂率标签 |
| `E_DAG_CYCLE` | `lumber_cut_guard` | 衍生特征依赖图存在环路或自引用 |
| `E_UNSUPPORTED_SCHEMA_VERSION` | `wood_ver_bridge` | 请求了未注册的契约版本号 |
| `EMPTY_PROBE_STREAM` | `humidity_welford` / `sensor_out_mux` | 有效探头或标签桶计数为 0 |
| `ZERO_POSITIVE_LABELS` | `humidity_welford` | 极度失衡桶中正样本（开裂）数量为 0 |
| `E_OOD_THERMODYNAMIC_VIOLATION` | `sensor_out_mux` | 探头读数违反热力学或含水率物理边界 |
| `E_STALE_CONTRACT_VERSION` | `wood_feat_vault` | 乐观锁提交的 `expected_version` 落后于库内最新版本 |
| `E_EXPORT_READONLY_FALLBACK` | `timber_feat_log` | 目标导出目录不可写，已记录回退诊断结果 |
| `E_STALE_CONFIG_GENERATION` | `schedule_issuance` | 结果绑定的 `config_hash`/schema 已被并发升版或回滚作废，禁止签发与写正式日志，转入隔离区 |
| `E_SCHEDULE_GENERATION_MISMATCH` | `schedule_issuance` | 结果绑定的 `schema_version` 与当前契约不一致 |
| `E_SCHEDULE_BATCH_NOT_FOUND` | `schedule_issuance` | 交接报告/重试引用的 `batch_id` 在签发台账中不存在（HTTP 404） |
| `E_SCHEDULE_BATCH_REQUEST_MISSING` | `schedule_issuance` | 批次未保存原始请求，无法按窑部分重试 |
| `E_SCHEDULE_CREDENTIAL_INVALID` | `schedule_issuance` | 凭证 token 签名/作用域校验失败或被篡改（HTTP 400） |
| `E_IDEMPOTENCY_KEY_CONFLICT` | `schedule_issuance` | 幂等键与不同批次绑定冲突 |
| `E_PARITY_INVARIANT_FAILED` | `qa_toolkit` / `kiln_frame_pack` | 混批（含树种打乱、空槽）逐窑结果与单跑误差 ≥ `1e-9` |
| `E_BENCH_TARGET_UNMET` | `qa_toolkit` | 千窑混批组帧峰值内存降幅未达 30% 或奇偶校验越界 |
| `E_FAULT_REPLAY_FAILED` | `qa_toolkit` | 超时重试幂等/升版回滚栅栏/交接回放检查存在失败项 |

## 5. 排程凭证签发、代际栅栏与重试幂等 (`schedule_issuance`)

### 5.1 代际绑定与签发栅栏
- 每个逐窑特征结果在计算完成时绑定三元组 `G = (contract_version, config_hash, schema_version)`，其中 `contract_version` 为 `kiln_contract_versions.version` 的单调修订序（bootstrap=1，每次 upgrade/rollback +1），`config_hash` 为规范 JSON 的 SHA-256。
- 签发（sign）前必须重新读取库内当前契约 `G_active`：
  - `config_hash == G_active.config_hash` 且 `schema_version == G_active.schema_version`：结果可签发；若仅单调修订序不同而内容哈希相同（回滚恢复了同一稳定参数集），允许签发但在凭证 `claims` 与决策 `detail` 中记录 `revision_realigned=true`。
  - 任一内容代际字段不一致：判定 `E_STALE_CONFIG_GENERATION` / `E_SCHEDULE_GENERATION_MISMATCH`，结果写入 `schedule_quarantine` 与 `schedule_kiln_ledger`，**不得**返回给排程作为有效特征、**不得**调用 `timber_feat_log.record` 写入 `kiln_feature_archive` 正式日志。
- 仅新签发的凭证对应一条正式归档记录；复用既有凭证时不重复写日志。

### 5.2 凭证结构与确定性 ID
- 凭证为 `TKF-CRED-<sha256(canonical(scope))[:24]>`，scope 含 `batch_id, kiln_id, input_fingerprint, feature_digest, contract_version, config_hash, schema_version, idempotency_key`，不含签发时间。
- Token 形如 `base64url(canonical(claims)).base64url(HMAC_SHA256(key, payload_b64))`，算法标识 `HMAC-SHA256`；密钥来自 `TKF_SIGNING_KEY`，缺省时在数据库同目录生成 `0600` 的 `.tkf_signing_key`，再缺省使用内置开发密钥。验签使用 `hmac.compare_digest` 并复核凭证 ID 与 scope 绑定。

### 5.3 重试幂等
- 客户端携带 `Idempotency-Key`（或请求体 `idempotency_key`）时，服务端在批次表 `UNIQUE(idempotency_key)` 上命中已完成批次即重建交接报告并返回 `replayed=true`（HTTP 头 `X-TKF-Replayed: 1`），不重新计算、不新增凭证。
- 无幂等键的同批重试由凭证表自然唯一键 `UNIQUE(batch_id, kiln_id, input_fingerprint, contract_version, config_hash)` 与 `INSERT OR IGNORE` + 回查保证：同一结果作用域只存在一张凭证，第二次决策为 `REUSED`。
- 部分重试 `retry(batch_id, kiln_ids?)` 仅重算指定窑（默认所有尚无凭证的窑），其余窑凭证保持不变；交接报告始终由只追加的 `schedule_kiln_ledger` 按窑最新状态重建全批口径。

### 5.4 混批一致性与内存界
- 混算长短窑（不同 `zones` 数）、打乱树种/窑序、追加空槽或空窑时，逐窑输出（有效槽归一值、`valid_mask`、`pooled_mean/max`、tier 选择与桥接字段）与该窑单跑的最大绝对误差 `< 1e-9`（实现上 peer 池严格按窑构建、Welford 快照在批前冻结、池化仅统计 `valid_mask=1` 槽位）。
- 千窑混合长短批（确定性形状：短窑 1–3 区、长窑 6–8 区，10 个 v3 字段）组帧峰值内存：旧嵌套元组双矩阵路径为基线，`array('d')` 紧凑列存与无矩阵流式摘要路径的 `tracemalloc` 峰值降幅均须 `≥ 30%`（参考实测：紧凑约 44%、流式约 58%），且紧凑/流式与旧路径有效槽位最大差为 `0.0`。
