import os
from datetime import datetime, timedelta
from airflow.sdk import dag
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

DOCKER_URL = os.getenv("DOCKER_URL", "tcp://host.docker.internal:2375")
CONTAINER_FOLDER = "/opt/airflow/data_share_c06"

SCAN_AND_PUSH_SCRIPT = r"""
import base64
import json
import mimetypes
import os
import re
from datetime import datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


TIME_FORMATS = (
    "%Y%m%d-%H%M%S",
    "%Y%m%dT%H%M%S",
    "%Y-%m-%d-%H%M%S",
    "%Y-%m-%dT%H%M%S",
    "%Y%m%d-%H-%M-%S",
    "%Y%m%dT%H-%M-%S",
    "%Y-%m-%d-%H-%M-%S",
    "%Y-%m-%dT%H-%M-%S",
)
SUPPORTED_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".gif"}


def normalize_time(value):
    for time_format in TIME_FORMATS:
        try:
            return datetime.strptime(value, time_format).strftime(
                "%d/%m/%YT%H:%M:%S"
            )
        except ValueError:
            continue
    return None


def get_image_info(file_path):
    match = re.match(
        r"^(?P<cccd>[^_-]+)[_-](?P<created_at>.+)$",
        file_path.stem,
    )
    cccd = match.group("cccd") if match else file_path.stem
    created_at = normalize_time(match.group("created_at")) if match else None

    if created_at is None:
        created_at = datetime.fromtimestamp(file_path.stat().st_mtime).strftime(
            "%d/%m/%YT%H:%M:%S"
        )

    return cccd, created_at


def push_image(file_path, api_url, access_key, max_attempts=2):
    cccd, created_at = get_image_info(file_path)
    mime_type = mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"

    with file_path.open("rb") as image_file:
        image_base64 = base64.b64encode(image_file.read()).decode("ascii")

    payload = {
        "SoDinhDanh": cccd,
        "HinhAnh": f"data:{mime_type};base64,{image_base64}",
        "created_at": created_at,
    }
    request = Request(
        api_url,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "X-Access-Key": access_key,
        },
        method="POST",
    )

    last_error = None
    for attempt in range(1, max_attempts + 1):
        try:
            with urlopen(request, timeout=30) as response:
                status = response.status
                print(
                    f"[{cccd}] file={file_path.name} "
                    f"attempt={attempt} status={status}"
                )
                if 200 <= status < 300:
                    return
                last_error = RuntimeError(f"HTTP {status}")
        except HTTPError as exc:
            response_body = exc.read(200).decode("utf-8", errors="replace")
            last_error = RuntimeError(f"HTTP {exc.code}: {response_body}")
            print(f"[{cccd}] attempt={attempt} error={last_error}")
            if exc.code < 500:
                break
        except (URLError, TimeoutError) as exc:
            last_error = exc
            print(f"[{cccd}] attempt={attempt} error={exc}")

    raise RuntimeError(f"Không push được file {file_path}: {last_error}")


def scan_and_push():
    data_folder = Path(os.environ["DATA_FOLDER"])
    api_url = os.environ["API_SHARE_DATA_C06_URL"]
    access_key = os.environ["X_ACCESS_KEY"]

    if not data_folder.is_dir():
        raise FileNotFoundError(f"Thư mục không tồn tại: {data_folder}")

    files = sorted(
        path
        for path in data_folder.rglob("*")
        if path.is_file() and path.suffix.lower() in SUPPORTED_EXTENSIONS
    )
    print(f"Tìm thấy {len(files)} file ảnh trong {data_folder}.")

    success = 0
    failures = []
    for file_path in files:
        try:
            push_image(file_path, api_url, access_key)
            success += 1
        except Exception as exc:
            failures.append(file_path)
            print(f"[ERROR] {file_path}: {exc}")

    print(f"Hoàn thành: {success} thành công, {len(failures)} thất bại.")
    if failures:
        raise RuntimeError(f"Có {len(failures)} file push thất bại")


scan_and_push()
"""


@dag(
    dag_id="api_share_c06",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule="59 23 * * *",
    catchup=False,
    tags=["api_share_c06", "docker"],
)
def api_share_c06():
    host_folder = os.getenv(
        "DATA_SHARE_HOST_FOLDER",
        "D:\\SONET\\MigrateDataImage\\data_share_c06",
    )
    api_endpoint = os.getenv(
        "API_SHARE_DATA_C06_URL",
        "http://localhost:5051/api/v1/images",
    )
    access_key = os.getenv("X_ACCESS_KEY") or os.getenv(
        "X-Access-Key", "Testa05"
    )

    DockerOperator(
        task_id="scan_and_push_images",
        image="python:3.12-slim",
        command=["python", "-c", SCAN_AND_PUSH_SCRIPT],
        docker_url=DOCKER_URL,
        network_mode="host",
        auto_remove="force",
        force_pull=False,
        do_xcom_push=False,
        mount_tmp_dir=False,
        environment={
            "DATA_FOLDER": CONTAINER_FOLDER,
            "API_SHARE_DATA_C06_URL": api_endpoint,
        },
        private_environment={"X_ACCESS_KEY": access_key},
        mounts=[
            Mount(
                source=host_folder,
                target=CONTAINER_FOLDER,
                type="bind",
                read_only=True,
            )
        ],
    )


api_share_c06()
