"""Tạo Oracle ROWID chunks và ghi PostgreSQL trực tiếp từ Airflow."""

import logging
import os
import re
import uuid
from datetime import datetime
from pathlib import Path

import oracledb
import psycopg2
from airflow.sdk import dag, task
from psycopg2 import sql
from psycopg2.extras import execute_batch


LOG = logging.getLogger(__name__)
DEFAULT_CONFIG = Path(__file__).resolve().parent.parent / "config" / "init_chunk_data.env"

# Dùng chung danh sách bảng với DAG trigger_worker_migrate_multi_tables.
ORACLE_TABLES = [
    table_name.strip().upper()
    for table_name in os.getenv(
        "MIGRATE_ORACLE_TABLES", "IMAGES,IMAGES_ARCHIVE"
    ).split(",")
    if table_name.strip()
]


def validate_oracle_tables() -> None:
    if not ORACLE_TABLES:
        raise ValueError("MIGRATE_ORACLE_TABLES không được để trống")

    seen = set()
    for table_name in ORACLE_TABLES:
        if not re.fullmatch(r"[A-Z][A-Z0-9_$#]*", table_name):
            raise ValueError(f"Tên bảng Oracle không hợp lệ: {table_name!r}")
        if table_name in seen:
            raise ValueError(
                f"Tên bảng bị lặp trong MIGRATE_ORACLE_TABLES: {table_name}"
            )
        seen.add(table_name)


validate_oracle_tables()


def read_config() -> dict[str, str]:
    path = Path(os.getenv("INIT_CHUNK_ENV_FILE", str(DEFAULT_CONFIG)))
    if not path.is_file():
        raise FileNotFoundError(f"Không tìm thấy cấu hình: {path}")
    values = {}
    for number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise ValueError(f"Dòng {number} trong {path} không có dấu =")
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    required = (
        "ORACLE_USER", "ORACLE_PASSWORD", "ORACLE_HOST", "ORACLE_PORT",
        "ORACLE_SERVICE_NAME", "POSTGRES_USER", "POSTGRES_PASSWORD",
        "POSTGRES_DB", "POSTGRES_HOST", "POSTGRES_PORT",
    )
    missing = [key for key in required if not values.get(key)]
    if missing:
        raise ValueError(f"Thiếu biến trong {path}: {', '.join(missing)}")
    return values


def prepare_postgres(conn, cfg: dict[str, str]) -> None:
    schema = sql.Identifier(cfg.get("POSTGRES_SCHEMA", "public"))
    chunks = sql.Identifier(cfg.get("TABLE_INSERT_METADATA_MONITOR", "migration_chunks"))
    metadata = sql.Identifier(cfg.get("TABLE_INSERT_METADATA", "images_metadata"))
    statements = (
        sql.SQL("""
            CREATE TABLE IF NOT EXISTS {}.{} (
                chunk_id SERIAL PRIMARY KEY,
                table_name VARCHAR(100) NOT NULL,
                start_rowid VARCHAR(20) NOT NULL,
                end_rowid VARCHAR(20) NOT NULL,
                target_rows INTEGER,
                actual_rows INTEGER DEFAULT 0,
                rows_uploaded INTEGER DEFAULT 0,
                last_rowid_done VARCHAR(20),
                status VARCHAR(20) DEFAULT 'PENDING',
                worker_name VARCHAR(100),
                started_at TIMESTAMP,
                completed_at TIMESTAMP,
                error_message TEXT
            )
        """).format(schema, chunks),
        sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {}.{} (status, chunk_id)").format(
            sql.Identifier("idx_migration_status"), schema, chunks
        ),
        sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {}.{} (table_name, status, chunk_id)").format(
            sql.Identifier("idx_migration_table_status"), schema, chunks
        ),
        sql.SQL("""
            CREATE TABLE IF NOT EXISTS {}.{} (
                id BIGSERIAL PRIMARY KEY,
                key_record VARCHAR(255) NOT NULL UNIQUE,
                cccd VARCHAR(50) NOT NULL,
                s3_uri TEXT NOT NULL,
                row_id_oracle VARCHAR(20),
                created_at TIMESTAMPTZ DEFAULT NOW()
            )
        """).format(schema, metadata),
        sql.SQL("ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS row_id_oracle VARCHAR(30)").format(
            schema, metadata
        ),
        sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {}.{} (cccd)").format(
            sql.Identifier("idx_images_metadata_cccd"), schema, metadata
        ),
    )
    with conn.cursor() as cursor:
        for statement in statements:
            cursor.execute(statement)
    conn.commit()


def generate_chunks(conn, cfg: dict[str, str], table: str) -> list[tuple[str, str, str, int]]:
    owner = cfg.get("ORACLE_TABLE_OWNER", "IMGDATA").strip().upper()
    chunk_size = int(cfg.get("CHUNK_SIZE", "5000"))
    if chunk_size <= 0:
        raise ValueError("CHUNK_SIZE phải lớn hơn 0")

    # Không đụng vào Oracle task có sẵn hoặc của DAG run khác.
    prefix = cfg.get("ORACLE_CHUNK_TASK_NAME", "MY_CHUNK_TASK").strip().upper()
    task_name = f"{prefix[:100]}_{uuid.uuid4().hex[:12]}"
    with conn.cursor() as cursor:
        cursor.execute(
            "BEGIN DBMS_PARALLEL_EXECUTE.CREATE_TASK(task_name => :name); END;",
            {"name": task_name},
        )
        try:
            cursor.execute(
                """
                BEGIN
                    DBMS_PARALLEL_EXECUTE.CREATE_CHUNKS_BY_ROWID(
                        task_name => :name,
                        table_owner => :owner,
                        table_name => :table_name,
                        by_row => TRUE,
                        chunk_size => :chunk_size
                    );
                END;
                """,
                {"name": task_name, "owner": owner, "table_name": table, "chunk_size": chunk_size},
            )
            cursor.execute(
                """
                SELECT start_rowid, end_rowid
                FROM user_parallel_execute_chunks
                WHERE task_name = :name
                ORDER BY chunk_id
                """,
                {"name": task_name},
            )
            chunks = [(table, str(start), str(end), chunk_size) for start, end in cursor.fetchall()]
        finally:
            cursor.execute(
                "BEGIN DBMS_PARALLEL_EXECUTE.DROP_TASK(task_name => :name); END;",
                {"name": task_name},
            )
    if chunks:
        LOG.info("Đã tạo %s chunk cho %s.%s", len(chunks), owner, table)
    else:
        LOG.info("Không có chunk cho %s.%s (bảng hiện chưa có dữ liệu)", owner, table)
    return chunks


def save_chunks(conn, cfg: dict[str, str], chunks: list[tuple[str, str, str, int]]) -> None:
    schema = cfg.get("POSTGRES_SCHEMA", "public")
    table = cfg.get("TABLE_INSERT_METADATA_MONITOR", "migration_chunks")
    table_ref = sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(table))
    statement = sql.SQL("""
        INSERT INTO {} (table_name, start_rowid, end_rowid, target_rows, status)
        VALUES (%s, %s, %s, %s, 'PENDING')
    """).format(table_ref)
    with conn.cursor() as cursor:
        execute_batch(cursor, statement, chunks, page_size=1000)
    conn.commit()
    LOG.info("Đã ghi %s chunk vào %s.%s", len(chunks), schema, table)


@dag(
    dag_id="init_chunks",
    description="Tạo ROWID chunks bằng oracledb và lưu PostgreSQL bằng psycopg2",
    start_date=datetime(2022, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "airflow", "retries": 0},
    tags=["init_chunks", "oracle", "postgres"],
)
def init_chunks():
    @task
    def initialize():
        cfg = read_config()
        tables = list(ORACLE_TABLES)
        oracle_conn = None
        postgres_conn = None
        try:
            dsn = oracledb.makedsn(
                cfg["ORACLE_HOST"], int(cfg["ORACLE_PORT"]),
                service_name=cfg["ORACLE_SERVICE_NAME"],
            )
            oracle_conn = oracledb.connect(
                user=cfg["ORACLE_USER"], password=cfg["ORACLE_PASSWORD"], dsn=dsn
            )
            postgres_conn = psycopg2.connect(
                host=cfg["POSTGRES_HOST"], port=int(cfg["POSTGRES_PORT"]),
                dbname=cfg["POSTGRES_DB"], user=cfg["POSTGRES_USER"],
                password=cfg["POSTGRES_PASSWORD"],
            )
            prepare_postgres(postgres_conn, cfg)
            chunks = []
            for table_name in tables:
                chunks.extend(generate_chunks(oracle_conn, cfg, table_name))
            if chunks:
                save_chunks(postgres_conn, cfg, chunks)
            else:
                LOG.info("Cả %s bảng đều chưa có chunk; không ghi dữ liệu vào PostgreSQL", len(tables))
        except Exception:
            if postgres_conn is not None:
                postgres_conn.rollback()
            LOG.exception("Khởi tạo migration chunks thất bại")
            raise
        finally:
            if oracle_conn is not None:
                oracle_conn.close()
            if postgres_conn is not None:
                postgres_conn.close()

    initialize()


init_chunks()
