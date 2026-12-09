# 深度登记 · 宠物寄养匹配推荐线上特征版本演进与缺失兜底 (`pet_stay_features`)

- 领域：AI/ML - 搜索与推荐
- 规模：精简档 (`compact`)
- 核心机制：通过实时空笼遥测解析与 Welford 单趟在线归约实现数值稳定标准化及批填充不变性；利用半开 UTC 生效窗与 SQLite WAL 乐观锁推进特征视图版本并自动完成跨代字段映射；结合严格折外（OOF）平滑目标编码、新店冷启层级收缩与温度校准 OOD 拒识，输出由 `SHA-256` 多摘要缓存键保护且支持历史重放核验的精排特征包。
- 使用者与场景：寄养推荐精排特征工程与在线特征服务团队需要同时处理门店实时空笼遥测延迟、特征视图跨代升级与新入驻冷启门店缺少历史订单的问题，输出可直接进入精排打分且可逐条回放的合规特征包。

## 功能模块

| 模块 | 使用者动作 | 入口 | 核心文件 | 测试 |
|---|---|---|---|---|
| M1 空笼遥测解析 (`kennel_slice_reader`) | 标准化门店实时空笼与温湿度遥测并屏蔽填充行 | `POST /api/slices/normalize` | `src/pet_stay_features/kennel_slice_reader/ping_parser.py` `src/pet_stay_features/kennel_slice_reader/contracts.py` `src/pet_stay_features/kennel_slice_reader/service.py` | `tests/test_kennel_slice_reader.py` |
| M2 特征视图桥接 (`view_version_bridge`) | 注册半开时间窗视图版本、校验血缘并执行跨代字段桥接 | `POST /api/views` | `src/pet_stay_features/view_version_bridge/bridge_registry.py` `src/pet_stay_features/view_version_bridge/contracts.py` `src/pet_stay_features/view_version_bridge/service.py` | `tests/test_view_version_bridge.py` |
| M3 迟到遥测隔离 (`late_ping_quarantine`) | 拦截迟到水位心跳、零空笼门店与分布外异常遥测 | `POST /api/features/assemble` | `src/pet_stay_features/late_ping_quarantine/quarantine_gate.py` `src/pet_stay_features/late_ping_quarantine/contracts.py` `src/pet_stay_features/late_ping_quarantine/service.py` | `tests/test_late_ping_quarantine.py` |
| M4 品种折外编码 (`breed_oof_encoder`) | 拟合严格折外贝叶斯平滑品种×笼型目标编码 | `POST /api/oof/fit` | `src/pet_stay_features/breed_oof_encoder/oof_target_encoder.py` `src/pet_stay_features/breed_oof_encoder/contracts.py` `src/pet_stay_features/breed_oof_encoder/service.py` | `tests/test_breed_oof_encoder.py` |
| M5 新店冷启兜底 (`new_host_fallback`) | 对低样本新店执行城市×笼型层级收缩与自由能 OOD 拒识 | `POST /api/features/assemble` | `src/pet_stay_features/new_host_fallback/hierarchical_shrinkage.py` `src/pet_stay_features/new_host_fallback/contracts.py` `src/pet_stay_features/new_host_fallback/service.py` | `tests/test_new_host_fallback.py` |
| M6 快照哈希缓存 (`snapshot_key_cache`) | 检测血缘环路并维护视图/策略/编码器绑定快照缓存键 | `POST /api/views/{view_id}/promote` | `src/pet_stay_features/snapshot_key_cache/digest_cache.py` `src/pet_stay_features/snapshot_key_cache/contracts.py` `src/pet_stay_features/snapshot_key_cache/service.py` | `tests/test_snapshot_key_cache.py` |
| M7 精排特征台账 (`pet_feature_ledger`) | 组装精排特征包写入 WAL 账本并执行跨版本回放审计 | `POST /api/ledger/{ledger_id}/replay` | `src/pet_stay_features/pet_feature_ledger/audit_reconciler.py` `src/pet_stay_features/pet_feature_ledger/contracts.py` `src/pet_stay_features/pet_feature_ledger/service.py` | `tests/test_pet_feature_ledger.py` |
| M8 节假日批量编排 (`holiday_batch_orchestrator`) | 缺测占位防御隔离、系统主导合批/大店独立规划、有界流式处理与回滚发布守卫 | `POST /api/holiday/assemble` `POST /api/views/{view_id}/rollback` | `src/pet_stay_features/holiday_batch_orchestrator/defect_guard.py` `src/pet_stay_features/holiday_batch_orchestrator/batch_planner.py` `src/pet_stay_features/holiday_batch_orchestrator/stream_processor.py` `src/pet_stay_features/holiday_batch_orchestrator/rollback_guard.py` | `tests/test_holiday_batch_orchestrator.py` |

## 陷阱登记

| TRAP | 现象 | 朴素实现会怎样 | 本项目处理 | 处理位置 | 测试 |
|---|---|---|---|---|---|
| TRAP-25 | 同命名空间两个特征视图生效时间窗发生交叠 | 查询按插入顺序随机命中共存版本 | 采用半开区间 `[effective_from, effective_until)` 交集检查并阻断 | `src/pet_stay_features/view_version_bridge/bridge_registry.py:31` | `tests/test_view_version_bridge.py::TestViewVersionBridge::test_overlapping_half_open_windows_rejected` |
| TRAP-26 | 并发换版或陈旧提交覆盖当前生效视图 | 后写入无条件覆盖导致版本回退 | SQLite WAL 事务内 CAS 校验 `expected_lock_version`，冲突返回 409 | `src/pet_stay_features/core/kennel_wal.py:223` | `tests/test_view_version_bridge.py::TestViewVersionBridge::test_stale_lock_version_promotion_rejected` |
| TRAP-32 | 大偏移遥测值方差灾难性抵消与常数特征除零 | 朴素 `E[x^2]-E[x]^2` 出现负值开方 `NaN` 或零方差除零 | 单趟中心化 Welford 递推并将 `eps` 置于 `sqrt(var + eps)` 内 | `src/pet_stay_features/kennel_slice_reader/ping_parser.py:23` | `tests/test_kennel_slice_reader.py::TestKennelSliceReader::test_welford_large_offset_avoids_catastrophic_cancellation` |
| TRAP-42 | 全量数据或验证集标签泄漏进品种目标编码 | 验证集或同折样本标签改变训练集特征编码 | 严格排除 `is_val_or_future` 且对第 `k` 折仅聚合 `fold != k` 统计量 | `src/pet_stay_features/breed_oof_encoder/oof_target_encoder.py:32` | `tests/test_breed_oof_encoder.py::TestBreedOofEncoder::test_oof_excludes_validation_and_same_fold_labels` |
| TRAP-43 | 空总笼数、零历史入住或零支持折桶导致 `0/0` 崩溃 | 直接除法抛出 `ZeroDivisionError` 或误判高转化 | 显式空桶保护并返回 `EMPTY_CAGE_BUCKET` / `ZERO_STAY_HISTORY` / 先验回退 | `src/pet_stay_features/late_ping_quarantine/quarantine_gate.py:76` | `tests/test_late_ping_quarantine.py::TestLatePingQuarantine::test_empty_cage_bucket_quarantined_without_crash` |
| TRAP-44 | 异常高温/高延迟分布外门店以高置信度混入推荐 | 未校准分数对极端噪声给出高概率放行 | 对角 Mahalanobis 距离门限配合温度缩放自由能 `E(x) > tau` 拒识 | `src/pet_stay_features/new_host_fallback/hierarchical_shrinkage.py:58` | `tests/test_new_host_fallback.py::TestNewHostFallback::test_ood_anomalous_host_triggers_calibrated_energy_rejection` |
| TRAP-53 | 含填充位拼批推理与单条 `batch=1` 特征输出不一致 | 填充零行污染批均值方差并改变有效门店得分 | 解析与推理阶段严格屏蔽 `is_pad` 掩码并锁定单样本统计量 | `src/pet_stay_features/kennel_slice_reader/ping_parser.py:156` | `tests/test_kennel_slice_reader.py::TestKennelSliceReader::test_batch_one_vs_padded_batch_invariance` |
| TRAP-54 | 视图升级、策略改动或血缘成环后复用陈旧快照缓存 | 特征版本推进后仍命中旧版快照并产生血缘死循环 | 三色 DFS 检环并以 `SHA-256(code, view, schema, encoder, policy)` 自动失效旧缓存 | `src/pet_stay_features/snapshot_key_cache/digest_cache.py:14` | `tests/test_snapshot_key_cache.py::TestSnapshotKeyCache::test_view_promotion_evicts_stale_snapshot_cache` |
| TRAP-61 | 节假日缺测占位损坏（`NaN`/`__MISSING__` 等）让整批 `int()/float()` 抛错 | 一行损坏拖垮整批，所有有效门店都拿不到特征包 | 逐行防御式解析，损坏行结构化为 `DefectiveItem` 隔离，有效门店照常出包 | `src/pet_stay_features/holiday_batch_orchestrator/defect_guard.py:55` | `tests/test_holiday_batch_orchestrator.py::TestDefectDoesNotBlockValidStores::test_corrupt_row_quarantined_while_valid_packets_emitted` |
| TRAP-62 | 大店突发上报占满共享微批，新店被队头阻塞 | 跨店合批反让新店等待，冷启放行被延迟 | 大店判定仅依赖门店自身笼位规模/爆发窗口，从首条即隔离成独立微批，普通/新店合批且理由入账 | `src/pet_stay_features/holiday_batch_orchestrator/batch_planner.py:171` | `tests/test_holiday_batch_orchestrator.py::TestBatchPlanner::test_structurally_large_host_isolated_from_first_item` |
| TRAP-63 | 并发换版遇回滚，在途批仍发布撤回版本特征包 | 撤回视图的特征包被发布并写入不可变账本 | 发布前回滚守卫逐包校验，回滚视图包抑制且不入账，并对账回滚后零入账 | `src/pet_stay_features/holiday_batch_orchestrator/rollback_guard.py:48` | `tests/test_holiday_batch_orchestrator.py::TestRollbackGuard::test_rolled_back_packets_suppressed_and_not_ledgered` |
| TRAP-64 | 整批物化解析/特征导致峰值内存随上报量线性膨胀 | 高峰 OOM，整批返回慢且抖动 | 在线规划器逐组关闭即处理并释放中间对象，活跃工作集受最大单组约束 | `src/pet_stay_features/holiday_batch_orchestrator/stream_processor.py:74` | `tests/test_holiday_batch_orchestrator.py::TestResourceAndOrdering::test_working_set_bounded_by_group_not_total_upload` |

## 对账与不变量规则

- 批不变性不变量：`batch=1` 与包含 `is_pad=True` 填充行的混批推理输出误差 `< 1e-6`，且填充行不计入有效包与统计量。
- 隔离与零穿越不变量：OOF 编码绝不读取未来或验证折标签，已被隔离的 `QUARANTINED_OOD` / `QUARANTINED_EMPTY` 门店其 `allow_serving=False` 且 `ranking_score_hint == 0.0`。
- 节假日重拆一致性不变量：同一批数据任意拆分为多个微批/多次上报，单店 `bridged_features`、`ranking_score_hint`、`is_cold_start` 与冷启放行结论与单次整批、逐条 `assemble_single` 完全一致（合批仅改调度，不改数学）。
- 回滚发布不变量：回滚视图的特征包 `allow_serving=False`、`ranking_score_hint == 0.0` 且不写入 `feature_ledger`；回滚时间戳之后该视图入账行数必须为 0，否则触发 `ROLLBACK_LEDGER_VIOLATION`。
- 合批可审计不变量：每个微批在 `batch_decision_ledger` 留有 `merge_decision` 与机器可读 `decision_reason`，大店独立隔离与跨店合批的选择均可回放。

## 已知不覆盖

- 当前在线特征包组装面向单机单库 SQLite WAL 特征视图调度，不包含跨多地域数据中心分布式一致性协议。
