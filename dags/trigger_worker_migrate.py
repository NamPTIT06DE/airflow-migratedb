import os
# import shlex
from datetime import datetime

from airflow.sdk import dag, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount
# from airflow.providers.ssh.operators.ssh import SSHOperator


WORKER_IMAGE = os.getenv(
    "MIGRATE_WORKER_IMAGE", "namnguyendevsonet/migrate-data:v3"
)
# SSH_CONN_ID = os.getenv("DOCKER_HOST_SSH_CONN_ID", "docker_host_run_images")
# WORKER_ENV_FILE = os.getenv(
#     "MIGRATE_WORKER_ENV_FILE",
#     "/home/nguyennam/SONET/airflow-migratedb/config/worker_migrate.env",
# )
NUM_WORKERS = int(os.getenv("MIGRATE_NUM_WORKERS", "3"))
NUM_CHUNKS_PER_WORKER = int(os.getenv("MIGRATE_CHUNKS_PER_WORKER", "1"))
MIN_SUCCESS_RATIO = 0.90
FAILED_LOGS_HOST_DIR = os.environ["MIGRATE_FAILED_LOGS_HOST_DIR"]
FAILED_LOGS_CONTAINER_DIR = "/app/failed_records"


# def _docker_worker_command() -> str:
#     """Chạy một worker bằng image có sẵn trên Docker host."""
#     return " ".join(
#         [
#             "docker run",
#             "--pull=never",
#             "--rm",
#             "--network",
#             "host",
#             "--add-host",
#             "host.docker.internal:host-gateway",
#             "--env-file",
#             shlex.quote(WORKER_ENV_FILE),
#             shlex.quote(WORKER_IMAGE),
#             "--nums_pull_chunk",
#             str(NUM_CHUNKS_PER_WORKER),
#         ]
#     )


@dag(
    dag_id="trigger_worker_migrate",
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    template_searchpath="/opt/airflow/config",
)
def trigger_worker_migrate():
    workers = []

    for i in range(NUM_WORKERS):
        # Phương án SSHOperator trước đây (giữ lại để có thể chuyển về):
        # worker_task = SSHOperator(
        #     task_id=f"trigger_worker_migrate_{i}",
        #     ssh_conn_id=SSH_CONN_ID,
        #     command=_docker_worker_command(),
        #     cmd_timeout=None,
        #     get_pty=True,
        #     do_xcom_push=True,
        # )

        worker_task = DockerOperator(
            task_id=f"trigger_worker_migrate_{i}",
            image=WORKER_IMAGE,
            user=f"{os.getenv('AIRFLOW_UID', '50000')}:0",
            command=f"--nums_pull_chunk {NUM_CHUNKS_PER_WORKER}",
            docker_url="unix:///var/run/docker.sock",
            network_mode="platform_default",
            extra_hosts={"host.docker.internal": "host-gateway"},
            env_file="worker_migrate.env",
            environment={"MIGRATE_FAILED_LOGS_DIR": FAILED_LOGS_CONTAINER_DIR},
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
            xcom_all=False,
        )

        workers.append(worker_task)

    @task
    def monitor_worker_job(**context):
        """Pull XCom từ tất cả worker, log chi tiết và trả về JSON thống kê chunk."""
        import base64
        import json
        from datetime import datetime, timezone

        ti = context["ti"]

        total_rows_success = 0
        total_chunks = 0
        total_chunks_success = 0
        all_chunks = []

        for i in range(NUM_WORKERS):
            xcom_log = ti.xcom_pull(task_ids=f"trigger_worker_migrate_{i}")

            if not xcom_log:
                print(
                    f"[WORKER {i}] Không có XCom (worker có thể đã lỗi hoặc không chạy)"
                )
                continue

            # DockerOperator trả về dòng log cuối (JSON từ worker).
            # Giữ hỗ trợ Base64 nếu sau này chuyển lại sang SSHOperator.
            if isinstance(xcom_log, bytes):
                xcom_log = xcom_log.decode("utf-8", errors="replace")
            elif isinstance(xcom_log, str):
                try:
                    xcom_log = base64.b64decode(
                        xcom_log, validate=True
                    ).decode("utf-8", errors="replace")
                except (ValueError, UnicodeDecodeError):
                    # Giữ nguyên nếu backend XCom đã trả stdout dạng text.
                    pass

            try:
                if isinstance(xcom_log, str):
                    # Tự động tìm đoạn JSON bắt đầu từ { đến } cuối cùng
                    start_idx = xcom_log.find("{")
                    end_idx = xcom_log.rfind("}")
                    if start_idx != -1 and end_idx != -1 and end_idx > start_idx:
                        json_str = xcom_log[start_idx : end_idx + 1]
                        xcom_log = json.loads(json_str)
                    else:
                        print(f"[WORKER {i}] Output không chứa JSON: {xcom_log}")
                        continue
            except Exception as e:
                print(f"[WORKER {i}] Lỗi parse XCom: {e}")
                continue

            details = xcom_log.get("details", [])

            print(f"\n[WORKER {i}] total_chunks={xcom_log.get('total_chunks', 0)}")
            for detail in details:
                rows = detail.get("total_rows_success", 0)
                status = detail.get("status", "UNKNOWN")
                total_rows_success += rows
                total_chunks += 1
                if status == "COMPLETE":
                    total_chunks_success += 1

                all_chunks.append({**detail, "worker_id": i})

        # --- Tổng kết log ---
        print(f"\n{'='*40}")
        print(f"=== TỔNG KẾT MIGRATE ===")
        print(f"{'='*40}")
        print(f"Tổng chunks        : {total_chunks}")
        print(f"Chunks thành công  : {total_chunks_success}")
        print(f"Tổng rows migrated : {total_rows_success}")
        print(f"{'='*40}")

        # --- JSON thống kê trả về XCom ---
        summary = {
            "run_at": datetime.now(timezone.utc).isoformat(),
            "number_worker": NUM_WORKERS,
            "total_chunks": total_chunks,
            "chunks_success": total_chunks_success,
            "total_rows_success": total_rows_success,
            "chunks": all_chunks,
        }

        return summary

    @task.short_circuit
    def check_trigger_comeback(**context):
        ti = context["ti"]
        summary = ti.xcom_pull(task_ids="monitor_worker_job")

        if not summary:
            print("Không tìm thấy summary từ monitor_worker_job, dừng.")
            return False

        total_chunks = summary.get("total_chunks", 0)
        chunks_success = summary.get("chunks_success", 0)

        if total_chunks == 0:
            print("Không có chunk nào được xử lý không trigger tiếp.")
            return False

        ratio_success = chunks_success / total_chunks
        print(
            f"Tỷ lệ thành công: {ratio_success:.2%} ({chunks_success}/{total_chunks})"
        )

        if ratio_success > MIN_SUCCESS_RATIO:
            print("Tỷ lệ thành công vượt 90%. Kích hoạt lần migrate tiếp theo!")
            return True

        chunks_failed = total_chunks - chunks_success
        print(
            f"Có {chunks_failed} chunk lỗi trong lần chạy hiện tại; "
            "tỷ lệ thành công chưa vượt 90%, không trigger lần tiếp theo."
        )
        return False

    trigger_comeback = TriggerDagRunOperator(
        task_id="trigger_next_migrate_run",
        trigger_dag_id="trigger_worker_migrate",
        reset_dag_run=True,
        wait_for_completion=False,
    )

    monitor = monitor_worker_job()
    check = check_trigger_comeback()

    workers >> monitor >> check >> trigger_comeback


dag_instance = trigger_worker_migrate()
