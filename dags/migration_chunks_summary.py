"""In tổng hợp tiến độ migration theo bảng từ PostgreSQL vào log Airflow."""

from datetime import datetime

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task


POSTGRES_CONN_ID = "postgres_cccd"
CHUNKS_TABLE = "public.migration_chunks"
PREFERRED_STATUSES = ("PENDING", "PAUSED", "IN_PROGRESS", "COMPLETED", "FAILED")


@dag(
    dag_id="migration_chunks_summary",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
    tags=["migration", "postgres", "summary"],
)
def migration_chunks_summary():
    @task
    def print_summary():
        rows = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_records(
            f"""
            SELECT table_name,
                   COALESCE(status, 'UNKNOWN') AS status,
                   COUNT(*) AS chunk_count,
                   COALESCE(SUM(actual_rows), 0) AS actual_rows,
                   COALESCE(SUM(rows_uploaded), 0) AS rows_uploaded
            FROM {CHUNKS_TABLE}
            GROUP BY table_name, COALESCE(status, 'UNKNOWN')
            ORDER BY table_name, status
            """
        )
        if not rows:
            print(f"Bảng {CHUNKS_TABLE} chưa có chunk nào.")
            return

        summaries = {}
        all_statuses = set()
        for table_name, status, chunk_count, actual_rows, rows_uploaded in rows:
            summary = summaries.setdefault(
                table_name,
                {"statuses": {}, "chunks": 0, "actual_rows": 0, "rows_uploaded": 0},
            )
            summary["statuses"][status] = int(chunk_count)
            summary["chunks"] += int(chunk_count)
            summary["actual_rows"] += int(actual_rows)
            summary["rows_uploaded"] += int(rows_uploaded)
            all_statuses.add(status)

        statuses = [status for status in PREFERRED_STATUSES if status in all_statuses]
        statuses += sorted(all_statuses - set(statuses))
        columns = ["TABLE_NAME", "TOTAL_CHUNKS", *statuses, "ACTUAL_ROWS", "ROWS_UPLOADED"]
        data = []
        totals = {"chunks": 0, "actual_rows": 0, "rows_uploaded": 0}
        status_totals = {status: 0 for status in statuses}

        for table_name, summary in summaries.items():
            data.append(
                [
                    table_name,
                    summary["chunks"],
                    *(summary["statuses"].get(status, 0) for status in statuses),
                    summary["actual_rows"],
                    summary["rows_uploaded"],
                ]
            )
            for key in totals:
                totals[key] += summary[key]
            for status in statuses:
                status_totals[status] += summary["statuses"].get(status, 0)

        data.append(
            [
                "TOTAL",
                totals["chunks"],
                *(status_totals[status] for status in statuses),
                totals["actual_rows"],
                totals["rows_uploaded"],
            ]
        )
        widths = [
            max(len(str(value)) for value in [column, *(row[index] for row in data)])
            for index, column in enumerate(columns)
        ]

        def format_row(values):
            return " | ".join(str(value).ljust(width) for value, width in zip(values, widths))

        print(f"TỔNG HỢP {CHUNKS_TABLE} THEO TABLE_NAME")
        print(format_row(columns))
        print("-+-".join("-" * width for width in widths))
        for row in data:
            print(format_row(row))
        print("TOTAL_CHUNKS và các cột trạng thái là số chunk, không phải số ảnh.")
        print("ACTUAL_ROWS và ROWS_UPLOADED là tổng giá trị đã lưu trong migration_chunks.")

    print_summary()


migration_chunks_summary()
