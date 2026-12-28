# 本地 Airflow 银行批次运行手册

本项目复用 `D:\airflow-local` 中的 Airflow 3.4.0、CeleryExecutor 和 Docker Compose。
常驻 Kafka 接收事件。手动 DAG 在现有 worker 上按顺序调用三个 Python CLI。
DuckDB 写连接关闭后才执行只读 SQL 和 CSV 导出，Tableau 使用保存的快照。
原有环境已按下文配置时，更新 DAG 只需部署一个文件。

## 部署与手动触发

在仓库根目录打开 PowerShell 7.3 或更高版本。首次使用需先完成下方的 worker 接入。
确认 Airflow UI 中该 DAG 没有运行中或排队中的批次。仓库中的
`infra/airflow/dags/banking_pipeline.py` 是正式源码。已有部署时先审阅差异，
确认目标文件没有尚未保留的手工修改。Git 的 diff 退出码 1 表示发现差异。

```powershell
$src = 'infra/airflow/dags/banking_pipeline.py'
$dst = 'D:/airflow-local/dags/banking_pipeline.py'
if (Test-Path -LiteralPath $dst) {
    Get-FileHash -LiteralPath $src,$dst
    git diff --no-index -- $dst $src
}
# 完成差异审阅后执行下列命令
Copy-Item -LiteralPath $src -Destination $dst -ErrorAction Stop
if ((Get-FileHash $src).Hash -ne (Get-FileHash $dst).Hash) { throw 'DAG hash mismatch' }
docker exec airflow-local-airflow-dag-processor-1 python -B -c "import runpy; d=runpy.run_path('/opt/airflow/dags/banking_pipeline.py')['banking_pipeline'](); d.validate(); print([(t.task_id, t.execution_timeout) for t in d.topological_sort()])"
```

等待 Airflow UI 识别当前代码版本，确认三个任务依次为 `publish_batch`、
`consume_batch`、`analyze_and_report`，超时依次为 150、630、150 秒，DAG 已解除暂停。
每次用新 UUID 和空的单分区 topic。从仓库根目录执行，保留本次输出的 ID。

```powershell
$id = [guid]::NewGuid().ToString()
$topic = "banking-airflow-$id"
$group = "$topic-consumer"
$groups = docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
if ($LASTEXITCODE -ne 0 -or $groups -contains $group) { throw 'Consumer group check failed' }
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $topic --partitions 1 --replication-factor 1
if ($LASTEXITCODE -ne 0) { throw 'A fresh topic is required' }
$conf = @{batch_run_id=$id; customer_count=5} | ConvertTo-Json -Compress
docker exec airflow-local-airflow-scheduler-1 airflow dags trigger AA_banking_pipeline --run-id "manual__banking_$id" --conf $conf -o json
```

命令返回 `queued` 表示已提交。等待该 run 的三个任务成功，再检查 XCom 和磁盘。
使用 UI 触发时，可在创建 topic 后用同样的 UUID 和人数填写 Trigger 表单，
CLI 和 UI 任选一个执行。Airflow run ID 用于找日志，业务 UUID 用于找数据。

| 任务 | 批次核验 | CLI / Task 超时 |
|---|---|---|
| publish_batch | 先规范化 UUID，检查 batch 目录、DuckDB 文件及 WAL、export 目录均未占用。CLI 返回 0，broker 的 acknowledged 数需等于 manifest 中的事件数，failed 和 pending 均为 0 | 120 / 150 秒。项目默认投递等待 30 秒，另有排队、生成和进程启动时间 |
| consume_batch | 将 acknowledged 作为消费上限。每条消息先写 DuckDB，再同步提交 offset。新批次要求 received、inserted、committed 都等于 acknowledged，duplicate、replayed、rejected 都为 0 | 600 / 630 秒。最多 100 位客户、每位最多 7 条事件，每条都有数据库和 broker 提交。另设 60 秒空闲上限 |
| analyze_and_report | 使用同一 DB、UUID 和 `--strict`。核对导出 manifest 的批次、源 DB、质量状态和失败数，再核对七个文件名、SHA-256、表头与行数 | 120 / 150 秒。只分析一个本地小批次，外层另留 30 秒给日志、文件核验和任务收尾 |

这些时限是本地运行的等待上限，尚未对 100 位客户进行负载测试。XCom 只传批次 ID、
计数、topic/group、文件路径和质量状态。Kafka bootstrap 继承 worker 环境。
默认数据根目录为宿主机 `D:/airflow-local/banking-data`，对应 worker 的
`/var/opt/banking`。核验时按同一个 UUID 对照以下证据。

- `batches/<id>/manifest.json` 的 event_count、JSONL 哈希与 producer 日志及 XCom。
- 只读打开 `db/<id>.duckdb`，检查 `raw_events` 的唯一 event_id、`processed_messages` 的 topic/partition/offset 和 `rejected_events`。用下列命令直接向 broker 核对消费位点。
- `exports/<id>/manifest.json` 的 selection、source_files 和 datasets。逐批指标与数据库级 `07_ingestion_health.csv` 的统计范围不同。

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $group
.\.venv\Scripts\python.exe -B -m unittest discover -s tests -q
docker exec -w /opt/banking airflow-local-airflow-worker-1 python -B -m unittest discover -s tests -q
docker exec -w /opt/banking airflow-local-airflow-worker-1 python -B -m unittest discover -s infra/airflow/tests -q
```

## 失败批次处理

`schedule=None`、`catchup=False`、`max_active_runs=1`、`retries=0`。
遇到超时、进程非零退出或对账失败，保留原 topic、group、DB 和输出目录。先记录失败任务、
日志、最后确认的 offset 和已写入的数据。发送超时仍可能已有消息送达；消费超时也可能已提交部分进度。
重新触发演示使用全新 UUID，按上面的流程创建独立 topic。清除单个 task 再执行、
重置 offset、清空已有导出目录均不属于本版恢复流程。底层支持重放去重，DAG 的成功标准针对全新批次。
在严格质量检查返回 2 时保留 CSV 供排查；不完整导出也保留现场。
路径占用检查针对单个 worker、同一共享数据目录；本地路径不能证明 Kafka topic 为空。

## 文件和目录

| 文件 | 用途 |
|---|---|
| `Dockerfile.banking-worker` | 继承 `apache/airflow:3.4.0` 和现有镜像用户。安装 `confluent-kafka==2.15.1`、`duckdb==1.5.5`，固定 Airflow 版本。基础镜像已包含 `pytz==2026.6`。 |
| `docker-compose.banking.yaml` | 仅覆盖 `airflow-worker` 的镜像、入口、项目环境变量和两个挂载。复用原 Compose 的 `celery worker` command、健康检查、`DUMB_INIT_SETSID=0` 和运行用户。 |
| `worker_entrypoint.py` | 在 worker 内监听 `127.0.0.1:9092`，双向转发到 `host.docker.internal:9092`。绑定成功后，父进程用 `exec` 进入原 `/entrypoint`。`dumb-init` 仍为 PID 1，Celery 仍是它跟踪的主进程。转发子进程随容器生命周期结束。 |

源码与 SQL 共用银行仓库到 `/opt/banking` 的一个只读挂载。独立的
`D:\airflow-local\banking-data` 读写挂载到 `/var/opt/banking`，下设 `db/`、
`batches/` 和 `exports/`。默认 `BANKING_DB_PATH` 指向
`/var/opt/banking/db/airflow_demo.duckdb`。后续运行生产者和报表时需显式传入
位于读写挂载下的 `--output-dir` 和 `--export-dir`，并在 DuckDB 写进程退出后再分析。

## 启动与复核

从银行仓库根目录使用 PowerShell。覆盖文件随仓库分发，原学习环境 Compose
文件仍位于原目录。先记下 Kafka 容器 ID，下面的 `start` 使用已有容器。

```powershell
$env:BANKING_PROJECT_DIR = (Get-Location).Path.Replace('\', '/')
$env:BANKING_WORKER_DATA_DIR = 'D:/airflow-local/banking-data'
$base = 'D:/airflow-local/docker-compose.yaml'
$override = 'infra/airflow/docker-compose.banking.yaml'
$worker = 'airflow-local-airflow-worker-1'
foreach ($dir in 'db', 'batches', 'exports') {
    New-Item -ItemType Directory -Force -Path (Join-Path $env:BANKING_WORKER_DATA_DIR $dir) | Out-Null
}
docker compose start kafka
docker compose -f $base -f $override config --quiet
docker compose -f $base -f $override build airflow-worker
```

在更新前立即确认 Airflow UI 中没有 Queued 或 Running 的 DAG run，或用下方只读查询。
仅在查询成功且输出 `0` 时继续。若正在安排新的学习任务，先等任务结束再更新。

```powershell
$probe = @'
from airflow import settings
from sqlalchemy import text
with settings.engine.connect() as connection:
    connection.execute(text("SET TRANSACTION READ ONLY"))
    print(connection.execute(text("SELECT count(*) FROM dag_run WHERE state IN ('queued', 'running')")).scalar_one())
'@
docker exec $worker python -B -c $probe
```

```powershell
docker compose -f $base -f $override up -d --no-deps --no-build --pull never airflow-worker
docker compose -f $base -f $override ps --all
docker exec $worker airflow version
docker exec $worker python -B -m pip check
docker exec -w /opt/banking $worker python -B -m unittest discover -s tests -q
```

使用实际 Kafka 客户端做只读 metadata 验证。下面两条分别在 worker 和 Windows
运行同一个探针。探针会再次连接 broker 广播出来的地址。

```powershell
$probe = @'
from confluent_kafka.admin import AdminClient
for broker in AdminClient({"bootstrap.servers": "localhost:9092"}).list_topics(timeout=10).brokers.values():
    address = f"{broker.host}:{broker.port}"
    assert broker.id in AdminClient({"bootstrap.servers": address}).list_topics(timeout=10).brokers
    print("Reachable advertised broker:", address)
'@
docker exec $worker python -B -c $probe
.\.venv\Scripts\python.exe -B -c $probe
```

## 回滚 worker

再次确认没有 Queued 或 Running 的 DAG run，使用原 Compose 单独恢复 worker。
此命令不操作 Kafka、Postgres、Redis 或存储卷，隔离数据目录也会保留。

```powershell
docker compose -f D:/airflow-local/docker-compose.yaml up -d --no-deps --no-build --pull never airflow-worker
docker compose -f D:/airflow-local/docker-compose.yaml ps --all
```

## P1.1B 环境验证记录

- 构建成功，升级 worker 前 Airflow 元数据库中 Queued/Running DAG run 为 0。
  Worker 保持 Airflow 3.4.0、UID/GID `50000:0`，原有常驻服务全部 `healthy`。
- `confluent-kafka` 2.15.1、DuckDB 1.5.5、`pytz` 2026.6 全部导入成功，`pip check` 通过。
- Worker 实测可读源码和 SQL，源码挂载为只读。三个隔离子目录均通过临时文件读写检查。
- Kafka 容器 ID 未变。只读 metadata 探针在 Windows 和 worker 中均看到
  broker 1 广播 `localhost:9092` 和 9 个 topic。Worker 进一步以广播地址连接成功。
  `/proc/net/tcp*` 检查确认 worker 的 9092 仅监听 IPv4 loopback。
- 初次验证时的工作区测试为 **82 通过、1 失败**。失败项
  `test_analytics_script_finds_reports_from_another_working_directory` 预期标题包含
  `03_onboarding_funnel.sql`。接入前已有的 `run_analytics.py` 本地修改去掉了 `.sql`，
  Windows 单独复测同样失败。以 `6033b33` 的临时源码导出在同一个 worker 复测，
  **83 通过、0 失败**。临时导出已清除。
- 三个历史 DuckDB 文件的 SHA-256 前后一致。本轮没有运行银行发布、消费、导出任务或 DAG。

## P1.3B 正式版本验收

P1.3B 验收在 Airflow 3.4.0 的 `AA_banking_pipeline` 版本 3 上执行。
手动触发记录为 `manual__p13b_a7ee2a4e-7677-4ff1-a4a2-8d41c03b61e3`。
触发参数使用大写 UUID，三个任务首次成功，三个持久化 XCom 使用相同的小写 UUID。
5 位客户、5 个会话，20 条确认发送、接收、入库并提交进度。Kafka partition 0 的
已提交位点和日志末端均为 20，lag 为 0。DuckDB 的 20 条 payload 与 JSONL 按
offset 逐条吻合，账本均为 inserted，重复、拒绝、重放均为 0。15 项质量检查通过，
7 份 CSV 的 SHA-256、表头和行数经独立核对。漏斗为 5 → 4 → 4 → 2 → 2 → 2 → 1。
Windows 和 worker 各通过 83 项 MVP 测试，worker 另通过 12 项 DAG 测试，失败和跳过均为 0。
原 P1.1B 标题格式问题已在后续两端回归中验证通过。

JSONL SHA-256 为 `f536e4a416219fc6d31756b8d47649b4d1c8629ea9c5d2d42ec98a70a8124c6f`。
本批 DuckDB SHA-256 为 `441dfb012adff12ce7a4c5462e749ac798373ff8d3419dc1f2a2a08c89ffe30e`。
复核历史验收使用上述 ID 只读查看留存文件。新演示请使用随机新 ID。

## 本地部署边界

转发器只为本机开发设计。它依赖 Docker Desktop 的 `host.docker.internal`，以及
单 broker 广播 `localhost:9092` 的现有设置。多 broker、分布式 worker 或正式部署需
配置各运行环境都能访问的 Kafka listeners。现有 Celery 健康检查确认 worker 可响应，
Kafka 可达性需用独立探针验证。当前 Kafka 数据目录位于现有容器内部，避免重建 broker。
