"""Lần lượt migrate nhiều bảng Oracle, mỗi DAG run chỉ xử lý một bảng."""

import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task
from psycopg2 import sql
from migration_oracle_tables import ORACLE_TABLES


DAG_ID = "trigger_worker_migrate_multi_tables"
WORKER_IMAGE = os.getenv(
    "MIGRATE_WORKER_IMAGE", "namnguyendevsonet/migrate-data:v3"
)
WORKER_ENV_FILE = "/opt/airflow/config/worker_migrate.env"
WORKER_ENV_TEMPLATE = "worker_migrate.env"
FAILED_LOGS_HOST_DIR = os.environ["MIGRATE_FAILED_LOGS_HOST_DIR"]
FAILED_LOGS_CONTAINER_DIR = "/app/failed_records"

NUM_WORKERS_PER_TABLE = int(os.getenv("MIGRATE_WORKERS_PER_TABLE", "3"))
NUM_CHUNKS_PER_WORKER = int(os.getenv("MIGRATE_CHUNKS_PER_WORKER", "4"))
MIN_TABLE_SUCCESS_RATIO = 0.90


def _validate_config() -> None:
    if not ORACLE_TABLES:
        raise ValueError("ORACLE_TABLES không được để trống")
    if NUM_WORKERS_PER_TABLE <= 0:
        raise ValueError("MIGRATE_WORKERS_PER_TABLE phải lớn hơn 0")
    if NUM_CHUNKS_PER_WORKER <= 0:
        raise ValueError("MIGRATE_CHUNKS_PER_WORKER phải lớn hơn 0")

    seen = set()
    for table_name in ORACLE_TABLES:
        if not re.fullmatch(r"[A-Z][A-Z0-9_$#]*", table_name):
            raise ValueError(f"Tên bảng Oracle không hợp lệ: {table_name!r}")
        if table_name in seen:
            raise ValueError(
                f"Tên bảng bị lặp trong ORACLE_TABLES: {table_name}"
            )
        seen.add(table_name)


_validate_config()


def _read_env_file(path: str) -> dict[str, str]:
    """Đọc file KEY=VALUE dùng chung với container worker."""
    env_path = Path(path)
    if not env_path.is_file():
        raise FileNotFoundError(f"Không tìm thấy file cấu hình: {env_path}")

    values = {}
    for line_number, raw_line in enumerate(
        env_path.read_text(encoding="utf-8").splitlines(), 1
    ):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise ValueError(f"Dòng {line_number} trong {env_path} không có dấu =")
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()

    required = (
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    )
    missing = [key for key in required if not values.get(key)]
    if missing:
        raise ValueError(f"Thiếu biến trong {env_path}: {', '.join(missing)}")
    return values


def _parse_worker_output(raw_output, worker_number: int):
    """Tìm bản ghi JSON kết quả trong toàn bộ XCom log của DockerOperator."""
    if isinstance(raw_output, dict):
        candidates = [raw_output]
    else:
        entries = raw_output if isinstance(raw_output, list) else [raw_output]
        candidates = []
        for entry in reversed(entries):
            if isinstance(entry, bytes):
                entry = entry.decode("utf-8", errors="replace")
            if isinstance(entry, str):
                candidates.extend(reversed(entry.splitlines()))

    for candidate in candidates:
        if isinstance(candidate, str):
            try:
                candidate = json.loads(candidate.strip())
            except json.JSONDecodeError:
                continue
        if not isinstance(candidate, dict) or candidate.get("status") not in (
            "DONE", "NO_CHUNKS"
        ):
            continue

        details = candidate.get("details")
        if (
            not isinstance(details, list)
            or not isinstance(candidate.get("total_chunks"), int)
            or candidate["total_chunks"] != len(details)
            or any(not isinstance(detail, dict) for detail in details)
        ):
            raise ValueError(f"Worker {worker_number} trả JSON kết quả không hợp lệ")
        return candidate

    raise ValueError(
        f"Worker {worker_number} không có JSON kết quả trong XCom; "
        "kiểm tra log của task worker trước khi tiếp tục."
    )


@dag(
    dag_id=DAG_ID,
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    template_searchpath="/opt/airflow/config",
    tags=["migration", "oracle", "multi-table", "sequential"],
)
def trigger_worker_migrate_multi_tables():
    @task
    def select_current_table(**context):
        """Lấy bảng hiện tại từ dag_run.conf; mặc định bắt đầu ở bảng đầu."""
        conf = context["dag_run"].conf or {}
        raw_index = conf.get("table_index", 0)
        try:
            table_index = int(raw_index)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"table_index không hợp lệ: {raw_index!r}") from exc

        if table_index < 0 or table_index >= len(ORACLE_TABLES):
            raise ValueError(
                f"table_index={table_index} nằm ngoài danh sách "
                f"{len(ORACLE_TABLES)} bảng"
            )

        table_info = {
            "table_index": table_index,
            "table_name": ORACLE_TABLES[table_index],
            "total_tables": len(ORACLE_TABLES),
        }
        print(
            f"Xử lý bảng {table_index + 1}/{len(ORACLE_TABLES)}: "
            f"{table_info['table_name']}"
        )
        return table_info

    @task
    def monitor_current_batch(table_info: dict, worker_task_ids: list[str], **context):
        """Tổng hợp các chunk do nhóm worker xử lý trong DAG run hiện tại."""
        table_name = table_info["table_name"]
        task_instance = context["ti"]
        all_chunks = []
        chunks_success = 0
        chunks_failed = 0
        total_rows_fetched = 0
        total_rows_success = 0
        for worker_number, task_id in enumerate(worker_task_ids):
            raw_output = task_instance.xcom_pull(task_ids=task_id)
            worker_output = _parse_worker_output(raw_output, worker_number)
            details = worker_output.get("details", [])
            print(
                f"[{table_name}][WORKER {worker_number}] "
                f"total_chunks={len(details)}"
            )
            for detail in details:
                chunk_detail = {
                    **detail,
                    "table_name": table_name,
                    "worker_id": worker_number,
                }
                status = chunk_detail.get("status", "UNKNOWN")
                total_rows_fetched += int(chunk_detail.get("total_rows", 0) or 0)
                rows = int(chunk_detail.get("total_rows_success", 0) or 0)
                total_rows_success += rows

                if status == "COMPLETE":
                    chunks_success += 1
                else:
                    chunks_failed += 1

                all_chunks.append(chunk_detail)
                print(
                    f"[{table_name}][WORKER {worker_number}] "
                    f"chunk_id={chunk_detail.get('chunk_id')} "
                    f"status={status} rows={rows}"
                )

        summary = {
            "run_at": datetime.now(timezone.utc).isoformat(),
            "table_name": table_name,
            "table_index": table_info["table_index"],
            "number_workers": len(worker_task_ids),
            "total_chunks": len(all_chunks),
            "chunks_success": chunks_success,
            "chunks_failed": chunks_failed,
            "total_rows_fetched": total_rows_fetched,
            "total_rows_success": total_rows_success,
            "chunks": all_chunks,
        }

        print(f"\n{'=' * 60}")
        print(f"TỔNG KẾT LƯỢT CHẠY - TABLE {table_name}")
        print(f"Tổng chunks        : {summary['total_chunks']}")
        print(f"Chunks thành công  : {chunks_success}")
        print(f"Chunks thất bại    : {chunks_failed}")
        if summary["total_chunks"]:
            print(f"Tỷ lệ thành công   : {chunks_success / summary['total_chunks']:.2%}")
        print(f"Rows đã fetch     : {total_rows_fetched}")
        print(f"Rows thành công    : {total_rows_success}")
        print(f"{'=' * 60}")
        return summary

    @task
    def summarize_table(table_info: dict, batch_summary: dict):
        """Đọc PostgreSQL để tổng kết toàn bộ chunk của bảng hiện tại."""
        cfg = _read_env_file(WORKER_ENV_FILE)
        schema_name = cfg.get("POSTGRES_SCHEMA", "public")
        chunks_table = cfg.get(
            "TABLE_INSERT_METADATA_MONITOR", "migration_chunks"
        )   
        table_name = table_info["table_name"]

        connection = psycopg2.connect(
            host=cfg["POSTGRES_HOST"],
            port=int(cfg["POSTGRES_PORT"]),
            dbname=cfg["POSTGRES_DB"],
            user=cfg["POSTGRES_USER"],
            password=cfg["POSTGRES_PASSWORD"],
        )
        try:
            table_ref = sql.SQL("{}.{}").format(
                sql.Identifier(schema_name), sql.Identifier(chunks_table)
            )
            statement = sql.SQL(
                """
                SELECT
                    COUNT(*) AS total_chunks,
                    COUNT(*) FILTER (WHERE status = 'COMPLETED') AS completed,
                    COUNT(*) FILTER (WHERE status = 'FAILED') AS failed,
                    COUNT(*) FILTER (
                        WHERE status IN ('PENDING', 'PAUSED', 'IN_PROGRESS')
                    ) AS remaining,
                    COALESCE(SUM(actual_rows), 0) AS total_rows,
                    COALESCE(SUM(rows_uploaded), 0) AS rows_uploaded
                FROM {}
                WHERE table_name = %s
                """
            ).format(table_ref)
            with connection.cursor() as cursor:
                cursor.execute(statement, (table_name,))
                row = cursor.fetchone()
        finally:
            connection.close()

        table_summary = {
            "table_name": table_name,
            "table_index": table_info["table_index"],
            "total_tables": table_info["total_tables"],
            "total_chunks": int(row[0]),
            "chunks_completed": int(row[1]),
            "chunks_failed": int(row[2]),
            "chunks_remaining": int(row[3]),
            "total_rows": int(row[4]),
            "rows_uploaded": int(row[5]),
            "batch_summary": batch_summary,
        }
        # Chỉ tính các chunk đã có kết quả. Chia cho tổng chunk sẽ khiến
        # bảng lớn bị dừng ngay lượt đầu vì phần lớn vẫn còn PENDING.
        table_summary["chunks_processed"] = (
            table_summary["chunks_completed"] + table_summary["chunks_failed"]
        )
        table_summary["success_ratio"] = (
            table_summary["chunks_completed"] / table_summary["chunks_processed"]
            if table_summary["chunks_processed"] else 0.0
        )

        print(f"\n{'=' * 70}")
        print(
            f"TỔNG KẾT TOÀN BỘ TABLE {table_name} "
            f"({table_info['table_index'] + 1}/{table_info['total_tables']})"
        )
        print(f"Tổng chunks        : {table_summary['total_chunks']}")
        print(f"Chunks hoàn thành  : {table_summary['chunks_completed']}")
        print(f"Chunks thất bại    : {table_summary['chunks_failed']}")
        print(f"Chunks còn lại     : {table_summary['chunks_remaining']}")
        print(
            f"Tỷ lệ chunk đã xử lý: {table_summary['success_ratio']:.2%} "
            f"({table_summary['chunks_completed']}/{table_summary['chunks_processed']})"
        )
        print(f"Rows đã fetch/chunk: {table_summary['total_rows']}")
        print(f"Rows đã upload     : {table_summary['rows_uploaded']}")
        print(f"{'=' * 70}")
        return table_summary

    @task
    def decide_next_run(table_summary: dict):
        """Chỉ chạy tiếp khi tỷ lệ chunk đã xử lý vượt 90%."""
        current_index = table_summary["table_index"]
        table_name = table_summary["table_name"]

        if (
            table_summary["chunks_remaining"] > 0
            and table_summary["batch_summary"]["total_chunks"] == 0
        ):
            return {
                "continue": False,
                "reason": (
                    f"Table {table_name} còn chunk nhưng worker không lấy "
                    "được chunk nào; dừng để tránh lặp vô hạn."
                ),
            }

        if (
            table_summary["total_chunks"] > 0
            and table_summary["success_ratio"] <= MIN_TABLE_SUCCESS_RATIO
        ):
            return {
                "continue": False,
                "reason": (
                    f"Tạm dừng table {table_name}: tỷ lệ thành công "
                    f"{table_summary['success_ratio']:.2%} "
                    f"({table_summary['chunks_completed']}/{table_summary['chunks_processed']} "
                    "chunk đã có kết quả) "
                    f"chưa vượt {MIN_TABLE_SUCCESS_RATIO:.0%}."
                ),
            }

        if table_summary["chunks_remaining"] > 0:
            return {
                "continue": True,
                "next_table_index": current_index,
                "reason": (
                    f"Tiếp tục table {table_name}: tỷ lệ thành công "
                    f"{table_summary['success_ratio']:.2%}, còn "
                    f"{table_summary['chunks_remaining']} chunk."
                ),
            }

        next_index = current_index + 1
        if next_index < table_summary["total_tables"]:
            return {
                "continue": True,
                "next_table_index": next_index,
                "reason": (
                    f"Table {table_name} hết chunk "
                    f"({table_summary['chunks_completed']}/{table_summary['total_chunks']}); "
                    f"chuyển sang {ORACLE_TABLES[next_index]}."
                ),
            }

        return {
            "continue": False,
            "reason": "Đã xử lý xong toàn bộ danh sách bảng Oracle.",
        }

    @task.short_circuit
    def should_trigger_next(decision: dict):
        print(decision["reason"])
        return decision["continue"]

    table_info = select_current_table()
    workers = []
    worker_task_ids = []

    for worker_number in range(NUM_WORKERS_PER_TABLE):
        task_id = f"migrate_worker_{worker_number}"
        worker = DockerOperator(
            task_id=task_id,
            image=WORKER_IMAGE,
            user=f"{os.getenv('AIRFLOW_UID', '50000')}:0",
            command=f"--nums_pull_chunk {NUM_CHUNKS_PER_WORKER}",
            docker_url="unix:///var/run/docker.sock",
            network_mode="platform_default",
            extra_hosts={"host.docker.internal": "host-gateway"},
            env_file=WORKER_ENV_TEMPLATE,
            environment={
                "ORACLE_TABLE_NAME": (
                    "{{ ti.xcom_pull(task_ids='select_current_table')"
                    "['table_name'] }}"
                ),
                "MIGRATE_FAILED_LOGS_DIR": FAILED_LOGS_CONTAINER_DIR,
            },
            mounts=[
                Mount(
                    source=FAILED_LOGS_HOST_DIR,
                    target=FAILED_LOGS_CONTAINER_DIR,
                    type="bind",
                )
            ],
            mount_tmp_dir=False,
            auto_remove="force",
            force_pull=False,
            do_xcom_push=True,
            xcom_all=True,
        )
        table_info >> worker
        workers.append(worker)
        worker_task_ids.append(task_id)

    batch_summary = monitor_current_batch(table_info, worker_task_ids)
    workers >> batch_summary
    table_summary = summarize_table(table_info, batch_summary)
    decision = decide_next_run(table_summary)
    continue_next = should_trigger_next(decision)

    trigger_next_run = TriggerDagRunOperator(
        task_id="trigger_next_migrate_run",
        trigger_dag_id=DAG_ID,
        conf={
            "table_index": (
                "{{ ti.xcom_pull(task_ids='decide_next_run')"
                "['next_table_index'] }}"
            )
        },
        wait_for_completion=False,
    )

    continue_next >> trigger_next_run


dag_instance = trigger_worker_migrate_multi_tables()
