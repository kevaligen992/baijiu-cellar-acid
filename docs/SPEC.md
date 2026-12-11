# 数据契约与接口规范 (`SPEC.md`)

## 1. 窖池采样输入契约 (`PitReading`)

每条泥窖黄水与糟醅理化记录需包含以下字段：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `cellar_row_id` | `str` | 是 | 窖排编号，例如 `ROW-EAST-A` |
| `pit_code` | `str` | 是 | 窖池编号，例如 `PIT-A01` |
| `ferment_day` | `int` | 是 | 入窖发酵天数（非负整数） |
| `sample_seq` | `int` | 是 | 采样序号，与前三字段组成全局规范主键 |
| `titratable_acidity` | `float` | 是 | 黄水可滴定总酸（g/L） |
| `ester_ratio` | `float` | 是 | 己酸乙酯特征比值 |
| `mash_core_temp` | `float` | 是 | 糟醅芯温（°C） |
| `moisture_pct` | `float` | 是 | 糟醅含水率（%） |
| `cellar_age_years` | `int` | 否 | 窖龄（年），默认 `20` |
| `sample_weight` | `float` | 否 | 采样权重，默认 `1.0` |
| `pit_status` | `str` | 否 | 窖池状态，默认 `active`；`idle` / `maintenance` / `sealed_empty` / `retired` 自动掩码 |
| `is_padding` | `bool` | 否 | 填充槽位标识，默认 `false`；为 `true` 时零贡献隔离 |
| `target_acid_delta` | `float` | 否 | 目标酸度演进增量标签，默认 `0.0` |

## 2. 数值与状态摘要契约

### 2.1 微单位累加状态 (`CellarAccumulatorState`)
- 缩放常数：`MICRO_SCALE = 1_000_000_000`（`1e9`）。
- 关键整型字段：`active_count`、`weight_micro`、`acidity_weighted_micro`、`ester_weighted_micro`、`temp_weighted_micro`、`moisture_weighted_micro`、`target_delta_weighted_micro`、`acidity_sq_micro`。
- 摘要字段：`state_digest` 为上述 8 项整型字段规范拼接后的 SHA-256 十六进制字符串。

### 2.2 酸度演进模型权重 (`AcidityModelWeights`)
- 包含 `revision_id`、`epoch_fence`、`step_index` 以及五维参数 `(w_acidity, w_ester, w_temp, w_moisture, bias)`。
- 摘要字段：`weight_digest` 覆盖围栏、步次与 12 位小数格式化参数向量。

### 2.3 SQLite 账本表结构 (`distill_ckpt_db`)
1. `ledger_meta`：单行元数据表，维护 `current_epoch_id`、`current_epoch_fence`、`active_policy_revision`。
2. `distill_epochs`：检查点主表，按 `batch_key UNIQUE` 保证幂等，记录 `status`（`committed` / `rolled_back`）、序列化累加器、模型权重与摘要。`epoch_kind` 区分常规提交（`commit`）与撤回更正检查点（`correction`）；常规提交额外持久化 `cutoff_day`、`micro_batch_size` 以支持确定性重放，更正检查点以 `retract_pit_key` 记录被撤回的四元组主键。
3. `pit_commits`：单窖池微单位增量明细表，支持按四元组主键定位并标记 `retracted = 1`；酸败零权隔离窖也会写入零贡献行，`reading_json` 保存该条原始采样，使隔离窖可撤回且整批可重放。
4. `spoilage_holds`：酸败衰减与隔离审计表，记录 `decision_label`、`risk_logit`、`normalized_risk_prob`、`attenuation_weight`、`reason` 与 `policy_revision`；正式更正时按重放结果对受影响代次原子重建。

## 3. HTTP API 契约

所有接口响应 `Content-Type: application/json; charset=utf-8`。

### `GET /healthz`
返回 `200 OK`：
```json
{
  "status": "ok",
  "service": "baijiu_cellar_acid",
  "current_epoch_id": 1,
  "current_epoch_fence": 0,
  "active_policy_revision": 1,
  "journal_mode": "wal"
}
```

### `GET /routes`
返回 `200 OK`，包含全部已注册路由列表。

### `POST /api/v1/cellar/commit`
请求体：
```json
{
  "batch_key": "row-batch-2026-01",
  "cutoff_day": 35,
  "micro_batch_size": 8,
  "expected_epoch_id": 0,
  "policy_revision": 1,
  "readings": []
}
```
响应状态码：
- `200 OK`：提交成功或幂等重放（返回 `idempotent_replay` 标记、统计指标、更新后权重及摘要）；
- `400 Bad Request`：字段缺失、JSON 格式错误或策略/修订号校验失败；
- `409 Conflict`：乐观并发冲突（`expected_epoch_id` 或围栏不匹配）。

### `GET /api/v1/cellar/epochs?include_rolled_back=true`
返回当前账本元数据、检查点列表及 `spoilage_holds_count`。

### `POST /api/v1/cellar/retract`
请求体需提供 `cellar_row_id`、`pit_code`、`ferment_day`、`sample_seq` 与 `retract_batch_key`。成功返回 `200 OK` 及更正后最新 `state_digest`、`weight_digest` 与 `correction_mode`；未命中返回 `404 Not Found`。

正式更正语义（`correction_mode = "formal_replay"`）：
- 自误采样本所在来源代次（含此前已撤回样本的更早来源代次）起，按原 `cutoff_day` 与 `micro_batch_size` 确定性重放全部已提交批次，重放时排除撤回样本；
- 重放逐环节复现 ingest 掩码、移位矩对齐、酸败门控（含原策略版本与围栏）、微单位归约与微批梯度更新，因此更正后的酸度均值/摘要、酸败告警与模型权重与该样本从未采入时完全一致；
- 极端酸败隔离窖（衰减权重为 0、增量为零贡献）同样持久化并可撤回，撤回后其酸败隔离记录随重放原子清除或重建；
- 重放计算在写事务之外执行，最终更正检查点、`retracted` 标记与告警重建在单个 `BEGIN IMMEDIATE` 事务内提交，崩溃后不会出现半生效；同一 `retract_batch_key` 重放为幂等重放，并发新窖批提交不会被阻塞，仅在头代次前移时触发有限次乐观重试；
- 对早于重放字段迁移、缺少重放输入的历史账本，自动回退为 `correction_mode = "legacy_subtraction"` 的精确整型减法撤回。

### `POST /api/v1/cellar/rollback`
请求体需提供 `target_epoch_id`。成功返回 `200 OK` 及递增后的 `new_epoch_fence`、`new_policy_revision` 与恢复后摘要；目标不存在返回 `404 Not Found`。

## 4. CLI 命令行契约 (`python3 -m baijiu_cellar_acid.cli`)

| 子命令 | 主要参数 | 退出码与输出 |
| --- | --- | --- |
| `demo` | `--db`（默认 `:memory:`） | 退出码 `0`，输出样例提交结果、六拓扑一致性校验报告与账本状态 JSON |
| `bench` | `--items`、`--batches` | 退出码 `0`，输出 `throughput_items_per_sec`、`p95_ms`、`peak_memory_kb` 及线性内存探针 JSON |
| `fault-replay` | `--items`、`--cutoff-day` | 全部故障拦截且一致时退出码 `0`，否则返回 `2`，输出完整一致性与故障回放 JSON |
| `serve` | `--host`、`--port`、`--db` | 启动多线程 HTTP 服务并输出监听信息 JSON |

## 5. 二期契约扩展点

- 计划为 `/api/v1/cellar/commit` 增加可选的 `row_shard_digests` 预校验字段以支持边缘端前置比对；
- 计划增加 `GET /api/v1/cellar/spoilage-holds` 分页审计查询接口，便于车间质量巡检系统按窖排过滤。
