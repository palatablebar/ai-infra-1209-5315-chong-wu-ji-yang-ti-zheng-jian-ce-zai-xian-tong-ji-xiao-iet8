# 规格契约 · `pet_stay_features`

## 1. 子包依赖与单向有向无环图（DAG）

1. `kennel_slice_reader` → 仅依赖 `core.kennel_wal`。输入原始遥测批或单条样本（支持可选 `is_pad` 掩码），输出 `TelemetrySliceBatch` 与 Welford 在线标准化向量。
2. `view_version_bridge` → 仅依赖 `core.kennel_wal`。管理特征视图契约 `[effective_from, effective_until)` 半开区间与乐观锁状态迁移，输出 `ViewBridgePlan` 与迁移后特征字典。
3. `late_ping_quarantine` → 依赖 `core.kennel_wal`、`kennel_slice_reader.contracts`。执行迟到水位判定、空笼/零分母安全保护与基于斜向 Mahalanobis 距离的 OOD 异常门店隔离。
4. `breed_oof_encoder` → 依赖 `core.kennel_wal`、`kennel_slice_reader.contracts`、`view_version_bridge.contracts`。基于严格折外分组（仅用 `fold != k` 统计）拟合贝叶斯平滑目标编码并输出 `BreedEncodingResult`。
5. `new_host_fallback` → 依赖 `core.kennel_wal`、`kennel_slice_reader.contracts`、`late_ping_quarantine.contracts`、`breed_oof_encoder.contracts`。对低样本新店执行城市×笼型层级经验贝叶斯收缩，结合温度校准自由能判定 OOD 拒识。
6. `snapshot_key_cache` → 依赖 `core.kennel_wal`、`view_version_bridge.service`。检验特征血缘有向无环图并维护基于 `SHA-256(code_version, view_version, schema_digest, encoder_digest, policy_digest)` 的快照缓存。
7. `pet_feature_ledger` → 依赖各业务子包公开 `service`/`contracts`，汇总输出 `RankingFeaturePacket`，写入不可变 WAL 账本并提供跨版本回放漂移核验。
8. `holiday_batch_orchestrator` → 依赖 `core.kennel_wal`、`kennel_slice_reader.contracts`、`pet_feature_ledger.service`。在节假日集中上报场景下做防御式缺测占位隔离、系统主导的跨店合批/大店独立微批规划、有界流式处理与回滚版本发布守卫；规划只改变调度，特征计算始终复用单店 `assemble_single` 链路。

## 2. 核心数学与数值不变量

- **Welford 单趟在线方差**：递推 $\delta = x_i - \mu_{i-1}$，$\mu_i = \mu_{i-1} + \delta / i$，$M_{2,i} = M_{2,i-1} + \delta (x_i - \mu_i)$，标准化分母为 $\sqrt{\max(M_2 / n, 0) + \varepsilon}$，避免大偏移（如 `1e5 + 1e-4`）相减抵消或零方差除零。
- **严格折外目标编码（OOF）**：对第 $k$ 折样本分组 $(b, c)$，编码值 $e_k = \frac{S_{-k} + m \cdot \bar{y}_{-k}}{N_{-k} + m}$，其中 $S_{-k}, N_{-k}, \bar{y}_{-k}$ 严格排除当前折与未知未来测试集；若 $N_{-k}=0$ 则安全回退全局先验 $\bar{y}_{-k}$。
- **新店冷启层级收缩**：当门店样本数 $n < n_{\min}$，融合权重 $\alpha = \frac{n}{n + m_{\text{cold}}}$，输出 $\hat{p}_{\text{host}} = \alpha \cdot \bar{y}_{\text{host}} + (1 - \alpha) \cdot p_{\text{city,tier}}$。
- **批不变性（Batch Invariance）**：单条推理（`batch=1`）与混杂填充位的多条拼批推理（`batch=N`）在非掩码位置的输出特征误差 `< 1e-6`。节假日编排器将该不变量延伸到任意微批拆分：合批/独立分组只决定调度顺序，每个门店的特征始终经同一单店管线计算，故同一批数据无论如何拆组，特征值与冷启放行结论完全一致。
- **合批决策存储局部性**：门店是否被判定为“大店”只依赖门店自身状态——结构性笼位规模（`total_cages >= large_host_cage_threshold`）或该店滚动爆发窗口（仅保留最近 `2×burst_threshold` 个下标），与同批还出现哪些其他门店无关，因此重拆批次不会改变单店合批裁决。
- **有界流式工作集**：节假日上报逐条解析并喂入 `OnlineBatchPlanner`，微批一旦关闭立即处理并释放中间对象，活跃工作集上界由最大单组（`min(target_batch_size, max_merge_group_size)`）决定，而非整批上传量；`peak_memory_bytes` 度量的是最大同时存活组工作集（不含最终响应累积）。
- **回滚发布守卫**：发布前对每个特征包校验其绑定视图是否处于回滚登记中；回滚视图的包被抑制（`allow_serving=False`、`ranking_score_hint=0.0`、追加 `VIEW_VERSION_ROLLED_BACK`），既不发布也不写入 WAL 账本，且回滚时间戳之后该视图不得出现任何入账行。
- **缓存失效键**：`snapshot_key = SHA256(code_version, view_version, schema_digest, encoder_digest, policy_digest)`，任一视图版本或策略变更即自动失效重算。

## 3. 异常与隔离原因码表

| 原因码 | 触发场景 |
|---|---|
| `VIEW_WINDOW_OVERLAP` | 同一命名空间两版特征视图半开生效区间 `[effective_from, effective_until)` 重叠 |
| `STALE_LOCK_CONFLICT` | 视图换版提交的 `expected_lock_version` 与库内当前锁版本不匹配 |
| `LATE_PING_WATERMARK` | 遥测时间戳早于水位线减去最大允许迟到窗口 |
| `EMPTY_CAGE_BUCKET` | 门店总笼位数为 0 或训练折内某分类桶样本数为 0 |
| `OOD_HOST_REJECTED` | 门店传感器或响应特征偏移超出 OOD 距离/自由能门限 |
| `LINEAGE_CYCLE_DETECTED` | 特征视图跨代桥接或派生血缘图存在有向环 |
| `STALE_SNAPSHOT_EVICTED` | 视图版本或编码器参数摘要变更导致旧特征快照键失效 |
| `HOLIDAY_PLACEHOLDER_DEFECT` | 节假日上报行的缺测占位损坏（`NaN`/`inf`/`__MISSING__`/非数值/非法整数），该行被隔离而不拖垮整批，有效门店仍正常出包 |
| `VIEW_VERSION_ROLLED_BACK` | 特征包绑定的视图版本处于回滚登记中，发布前被抑制且不入账 |
| `ROLLBACK_LEDGER_VIOLATION` | 回滚时间戳之后仍出现该视图的 WAL 入账行，违反回滚发布不变量 |
