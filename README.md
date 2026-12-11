> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 浓香酿酒窖池黄水酸度发酵微批分片聚合与数值对齐引擎 (`baijiu_cellar_acid`)

本工程面向浓香型白酒泥窖发酵车间的黄水理化采样与糟醅酸度演进建模场景，提供基于 Python 3.11 纯标准库（零第三方依赖）的微批分片聚合、移位中心矩标准化、酸败异常窖池衰减隔离与 SQLite WAL 检查点账本服务。

核心数值目标：在单条流式输入、微批切分、整批提交、乱序到达、按窖排跨片归约以及注入空窖/填充槽位等不同执行拓扑下，保证黄水酸度聚合状态摘要、标准化中心矩与酸度演进模型参数更新的确定性数值对齐。

## 本地运行与快速探测

本机仅需 Python 3.11+ 环境，无需安装任何第三方依赖包即可直接运行测试与 CLI 探测：

```bash
# 1. 运行全量标准库单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 2. 若本机已安装 pytest，也可直接执行
pytest -q

# 3. 执行样例窖池数据端到端演练（输出结构化 JSON）
PYTHONPATH=src python3 -m baijiu_cellar_acid.cli demo

# 4. 执行吞吐、P95 延迟与线性内存基准探测
PYTHONPATH=src python3 -m baijiu_cellar_acid.cli bench --items 320 --batches 4

# 5. 执行多拓扑数值一致性与故障回放校验
PYTHONPATH=src python3 -m baijiu_cellar_acid.cli fault-replay --items 40

# 6. 启动本机 HTTP 诊断与控制服务（默认监听 8080）
PYTHONPATH=src python3 -m baijiu_cellar_acid.cli serve --host 127.0.0.1 --port 8080
```

## 领域架构与子系统划分

项目采用严格无环依赖（DAG）的 7 个独立领域子包，跨模块仅通过公开的 `contracts.py` 与 `service.py` 门面衔接：

| 子包路径 | 核心职责 |
| --- | --- |
| `src/baijiu_cellar_acid/pit_mash_ingest` | 泥窖黄水与糟醅理化数据解析、发酵天数因果截断（拦截未来天泄漏）、空窖/维护/填充/哨兵掩码零贡献隔离、按 `(cellar_row_id, pit_code, ferment_day, sample_seq)` 规范排序与微批/窖排切分 |
| `src/baijiu_cellar_acid/ester_acid_align` | 总酸、己酸乙酯比、糟醅芯温与水分的移位中心矩标准化（消除大偏置下的有效位抵消）、零方差与空桶安全兜底、极端酸度突增置信度稳定缩放 |
| `src/baijiu_cellar_acid/cellar_row_reduce` | 基于整型微单位缩放（`1e9`）的精确交换归约器，保障乱序/分片/微批/填充下的比特级一致摘要，并支持无漂移延迟窖池撤回 |
| `src/baijiu_cellar_acid/koji_param_accum` | 糟醅酸度演进回归模型微批梯度累加、终态全局 L2 范数裁剪、窖龄与步次衰减学习率调度、版本与代际围栏校验 |
| `src/baijiu_cellar_acid/spoilage_gate` | 醋酸酸败与超高酸异常窖池鲁棒中位数/MAD 识别、移位对数域极端分值归一化、软衰减与零权隔离门控、过期策略版本拦截 |
| `src/baijiu_cellar_acid/distill_ckpt_db` | SQLite WAL 持久化检查点账本（`distill_epochs`、`pit_commits`、`spoilage_holds`），支持 `BEGIN IMMEDIATE` 乐观并发、幂等提交键去重、延迟撤回与跨模块版本回滚隔离 |
| `src/baijiu_cellar_acid/ferment_parity` | 六拓扑（整批/单条/微批/乱序/跨窖排/注入填充）一致性校验器、`tracemalloc` 线性内存增长基线探针与故障回放验证框架 |

## HTTP 诊断与控制接口

服务端基于标准库 `http.server.ThreadingHTTPServer` 实现，提供以下 JSON 接口：

- `GET /healthz`：检查服务存活状态、当前检查点代次、围栏版本号与 SQLite WAL 日志模式。
- `GET /routes`：列出全部可用路由及说明。
- `POST /api/v1/cellar/commit`：提交窖池采样微批，执行因果截断、对齐、酸败门控、微单位归约与检查点落盘。
- `GET /api/v1/cellar/epochs`：查询历史提交与回滚后的检查点列表及酸败隔离记录统计。
- `POST /api/v1/cellar/retract`：对已提交的误采/迟到窖池单条记录执行**正式更正**：自该记录来源批次起确定性重放（对齐→酸败门控→微单位归约→模型梯度更新），使台账均值/摘要、酸败告警隔离记录与模型权重均与“该样本从未采入”逐比特一致；极端酸败隔离窖（零权增量）同样可撤回，重放与原子检查点提交支持崩溃恢复且按 `retract_batch_key` 幂等。无重放输入的历史账本自动回退到精确减法撤回。
- `POST /api/v1/cellar/rollback`：将账本回滚至目标检查点，同步递增跨模块围栏与策略版本以隔离旧累加器。

## 二期演进规划

当前版本聚焦单机多窖排分片对齐与 SQLite WAL 账本一致性，以下三个方向预留给二期迭代：

1. **多车间异步对账协议**：在现有跨窖排 `CellarAccumulatorState` 摘要基础上，扩展车间级 Merkle 树分段对账与断点续传。
2. **季节温湿度协变量建模**：在 `koji_param_accum` 中引入入窖曲药配比与环境温湿度的分层非线性特征交互项，适配跨季节发酵周期。
3. **在线漂移告警与自动策略回切**：基于 `spoilage_holds` 历史窗口统计自动触发酸败阈值再标定与灰度回滚审批。

## 可选容器化部署

如需在容器环境中运行 HTTP 诊断服务（宿主机端口 `18435` 映射容器 `8080`，仅包含单个 `app` 服务且无需联网装包），可使用以下命令：

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18435/healthz
docker compose down
```
