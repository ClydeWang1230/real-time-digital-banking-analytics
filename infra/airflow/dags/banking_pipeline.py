from airflow.sdk import dag, task, Param, get_current_context
import os
import sys
import subprocess
import json
import csv
import hashlib
from pathlib import Path
from datetime import timedelta
from uuid import UUID

DATA_ROOT = Path("/var/opt/banking")
EXPECTED_CSV = {
    "01_data_quality_checks.csv", "02_event_counts_by_type.csv",
    "03_onboarding_funnel.csv", "04_onboarding_kpis.csv",
    "05_channel_performance.csv", "06_session_journeys.csv",
    "07_ingestion_health.csv",
}

@dag(
    dag_id="AA_banking_pipeline",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    params={"batch_run_id":Param(type= 'string', format='uuid'),#这里的Param是定义参数及校验规则的 Class
            "customer_count":Param(5,type= 'integer', minimum=1,maximum=100),

            }
    )

def banking_pipeline():
    @task(execution_timeout=timedelta(seconds=150))
    def publish_batch():

        context=get_current_context()
        batch_run_id = str(UUID(context["params"]["batch_run_id"]))
        customer_count=context["params"]["customer_count"]

        batch_dir = DATA_ROOT / "batches" / batch_run_id
        db_path = DATA_ROOT / "db" / f"{batch_run_id}.duckdb"
        export_dir = DATA_ROOT / "exports" / batch_run_id
        for path in (batch_dir, db_path, Path(str(db_path) + ".wal"), export_dir):
            if os.path.lexists(path):
                raise FileExistsError(f"Batch ID already in use at {path}. Use a new UUID.")

        env=os.environ.copy()
        env["BANKING_KAFKA_TOPIC"]=f"banking-airflow-{batch_run_id}"
        env["BANKING_KAFKA_GROUP_ID"]=f"banking-airflow-{batch_run_id}-consumer"
        env["BANKING_DB_PATH"] = str(db_path)

        command=[
            sys.executable, #	获取当前 Worker 使用的 Python 解释器路径
            "-B", #不生成 Python 字节码缓存文件
            "-m", #模块方式
            "producer.producer",
            "--run-id", batch_run_id,
            "--seed", "42",
            "--base-time", '2026-11-08T00:00:00Z',
            "--customer-count",str(customer_count),
            "--output-dir", str(batch_dir.parent)
        ]

        result=subprocess.run(command,env=env, cwd="/opt/banking", capture_output=True,text=True, timeout=120)
        print(result.stdout)
        print(result.stderr)

        result.check_returncode()

        summary=None

        for line in result.stdout.splitlines():
            if line.startswith("Producer summary:"):
                summary=json.loads(line.removeprefix("Producer summary:"))
                break

        if summary is None:
            raise RuntimeError(f"Producer summary not found")

        acknowledged = summary["acknowledged"]

        manifest_path = batch_dir / "manifest.json"
        manifest= json.loads(manifest_path.read_text(encoding="utf-8"))

        event_count = manifest["event_count"]


        #**** Reconciliation **** Important !!!!!!!!!!!!!
        if manifest["simulation"]["run_id"] != batch_run_id:
            raise RuntimeError("Batch run ID mismatch")
        if acknowledged <=0 or acknowledged != event_count:
            raise RuntimeError("Producer event count mismatch")
        if summary["failed"] !=0 or summary["pending"] !=0:
            raise RuntimeError("Producer has failed or pending messages")


        # 通过XCOM返回数据
        return {
            "batch_run_id": batch_run_id,
            "acknowledged": acknowledged,
            "topic":env["BANKING_KAFKA_TOPIC"],
            "group_id":env["BANKING_KAFKA_GROUP_ID"],
            "db_path":env["BANKING_DB_PATH"],
            "event_count":event_count,
            "batch_manifest_path":str(manifest_path),
        }

    @task(execution_timeout=timedelta(seconds=630))
    def consume_batch(producer_result):
        #接受上游传下来的XCOM数据
        batch_run_id=producer_result["batch_run_id"]
        acknowledged=producer_result["acknowledged"]
        #也设置环境变量，但是是producer配置好的
        env = os.environ.copy()

        env["BANKING_KAFKA_TOPIC"] = producer_result["topic"]

        env["BANKING_KAFKA_GROUP_ID"] = producer_result["group_id"]

        env["BANKING_DB_PATH"] = producer_result["db_path"]

        #设置command,后面subprocessor要用
        command=[
            sys.executable, "-B", "-m", "consumer.consumer",
            "--max-messages", str(acknowledged),
            "--idle-timeout", "60"
        ]
        #用subprocessor执行consumer
        result=subprocess.run(
            command,
            cwd="/opt/banking",
            env=env,
            capture_output=True,
            text=True,
            timeout=600,
        )
        print(result.stdout)
        print(result.stderr)

        result.check_returncode()

        summary=None

        for line in result.stdout.splitlines():
            if line.startswith("Consumer summary:"):
                summary=json.loads(
                     line.removeprefix("Consumer summary:")
                )
                break
        if summary is None:
            raise RuntimeError(f"Consumer summary not found")

        received = summary["received"]
        committed = summary["committed"]
        inserted = summary["inserted"]

        duplicate= summary["duplicate"]
        rejected = summary["rejected"]
        replayed = summary["replayed"]

        if not (received==committed==inserted==acknowledged):
            raise RuntimeError(f"Consumer event count mismatch")

        if duplicate !=0 or rejected !=0 or replayed !=0:
            raise RuntimeError("Consumer contains unexpected records")

        return{
            "batch_run_id": batch_run_id,
            "acknowledged": acknowledged,
            "db_path":env["BANKING_DB_PATH"],
            "received": received,
            "committed": committed,
            "inserted": inserted,
            "duplicate": duplicate,
            "rejected": rejected,
            "replayed": replayed
        }

    @task(execution_timeout=timedelta(seconds=150))  #task 3 - 分析和导出报告
    def analyze_and_report(consumer_result):

        batch_run_id=consumer_result["batch_run_id"]
        db_path= consumer_result["db_path"]

        export_dir = DATA_ROOT / "exports" / batch_run_id

        command=[
            sys.executable, "-B","/opt/banking/run_analytics.py",  #调用原项目写好的run_analytics
            "--db-path", db_path,
            "--run-id", batch_run_id,
            "--export-dir", str(export_dir),
            "--strict" #遇到不合格的数据质量检查时，返回非零退出码
        ]

        result= subprocess.run(
            command,
            cwd="/opt/banking",
            capture_output=True,
            text=True,
            timeout=120,
        )
        print(result.stdout)
        print(result.stderr)
        result.check_returncode()

        export_manifest_path = export_dir / "manifest.json"

        export_manifest = json.loads(export_manifest_path.read_text(encoding="utf-8")) #用JSON把刚才的manifest读出来

        if export_manifest["selection"]["run_id"] != batch_run_id:
            raise RuntimeError("Export batch run ID mismatch")

        if export_manifest["source_database"] != db_path:
            raise RuntimeError("Export source database mismatch")
        if export_manifest["quality_passed"] is not True or export_manifest["error_checks"] != 0:
            raise RuntimeError("Data quality check failed")

        datasets = export_manifest["datasets"]
        if len(datasets) != len(EXPECTED_CSV) or {d["file"] for d in datasets} != EXPECTED_CSV:
            raise RuntimeError("Export manifest must list exactly the seven expected reports")
        if {p.name for p in export_dir.glob("*.csv")} != EXPECTED_CSV:
            raise RuntimeError("Export CSV file set mismatch")
        for dataset in datasets:
            path = export_dir / dataset["file"]
            if hashlib.sha256(path.read_bytes()).hexdigest() != dataset["sha256"]:
                raise RuntimeError(f"CSV checksum mismatch: {path.name}")
            with path.open(encoding="utf-8", newline="") as stream:
                rows = csv.reader(stream)
                if next(rows, None) != list(dataset["columns"]) or sum(1 for _ in rows) != dataset["rows"]:
                    raise RuntimeError(f"CSV header or row count mismatch: {path.name}")

        return {
            "batch_run_id": batch_run_id,
            "export_dir": str(export_dir),
            "export_manifest_path": str(export_manifest_path),
            "quality_passed": export_manifest["quality_passed"]
        }

    producer_result=publish_batch()
    consumer_result=consume_batch(producer_result)
    analyze_and_report(consumer_result)

banking_pipeline()
