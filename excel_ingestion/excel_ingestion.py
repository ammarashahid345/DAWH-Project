import os
import time
import shutil
from pathlib import Path
from datetime import datetime

import pandas as pd
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values
from fastapi import FastAPI, UploadFile, File, HTTPException

DB_CONFIG = {
    "host": "postgres",
    "port": 5432,
    "dbname": "pharma_dwh",
    "user": "airflow",
    "password": "airflow"
}

INBOX = Path("/opt/airflow/data/excel_inbox")
PROCESSED = Path("/opt/airflow/data/excel_processed")
FAILED = Path("/opt/airflow/data/excel_failed")

TABLE_MAP = {
    "pharmacy_sales": "ods_excel_pharmacy_sales_batch",
    "hospital_demand": "ods_excel_hospital_demand_batch"
}

app = FastAPI(title="Pharma Excel Ingestion API")


@app.get("/health")
def health():
    return {"status": "healthy", "service": "Excel Ingestion API"}


@app.post("/upload")
async def upload_excel(file: UploadFile = File(...)):
    if not file.filename.lower().endswith(".xlsx"):
        raise HTTPException(status_code=400, detail="Only .xlsx files are accepted")

    INBOX.mkdir(parents=True, exist_ok=True)
    destination = INBOX / Path(file.filename).name

    if destination.exists():
        raise HTTPException(status_code=409, detail="File already exists")

    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="Empty file")

    destination.write_bytes(content)

    return {
        "message": "Excel file received successfully",
        "filename": destination.name
    }


def get_target(filename):
    name = filename.lower()

    if name.startswith("pharmacy_sales"):
        return TABLE_MAP["pharmacy_sales"]

    if name.startswith("hospital_demand"):
        return TABLE_MAP["hospital_demand"]

    raise ValueError("Filename must start with pharmacy_sales or hospital_demand")


def log_batch(source_file, start_time, duration, rows, status, error=None):
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO analytics.batch_ingestion_log
                (source_file, start_time, end_time, duration_seconds,
                 rows_processed, batch_status, error_message)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (
                source_file, start_time, datetime.now(),
                round(duration, 2), rows, status, error
            ))
        conn.commit()
    finally:
        conn.close()


def process_excel(file_path):
    start_time = datetime.now()
    clock = time.perf_counter()
    source_file = file_path.name
    rows_processed = 0

    try:
        table_name = get_target(source_file)
        df = pd.read_excel(file_path, engine="openpyxl")

        conn = psycopg2.connect(**DB_CONFIG)

        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'ods'
                      AND table_name = %s
                    ORDER BY ordinal_position
                """, (table_name,))

                target_columns = [r[0] for r in cur.fetchall()]
                data_columns = [
                    c for c in df.columns if c in target_columns
                    and c not in ("source_file", "batch_id", "ingested_at")
                ]

                if not data_columns:
                    raise ValueError("No matching columns found in ODS table")

                df = df[data_columns]

                # Convert Excel serial numbers into proper dates
                date_columns = [
                    "SalesDate",
                    "PharmacyDeliveryDate",
                    "BatchExpiryDate",
                    "DemandMonth"
                ]

                for col in date_columns:
                    if col in df.columns:
                        numeric_dates = pd.to_numeric(df[col], errors="coerce")

                        if numeric_dates.notna().any():
                            df[col] = pd.to_datetime(
                                numeric_dates,
                                unit="D",
                                origin="1899-12-30",
                                errors="coerce"
                            ).dt.date
                        else:
                            df[col] = pd.to_datetime(
                                df[col],
                                errors="coerce"
                            ).dt.date

                # Convert Excel serial timestamps into UTC timestamps
                if "SalesTimestampUTC" in df.columns:
                    numeric_ts = pd.to_numeric(
                        df["SalesTimestampUTC"], errors="coerce"
                    )

                    converted_ts = pd.to_datetime(
                        numeric_ts,
                        unit="D",
                        origin="1899-12-30",
                        errors="coerce",
                        utc=True
                    )

                    non_numeric = numeric_ts.isna() & df["SalesTimestampUTC"].notna()

                    if non_numeric.any():
                        converted_ts.loc[non_numeric] = pd.to_datetime(
                            df.loc[non_numeric, "SalesTimestampUTC"],
                            errors="coerce",
                            utc=True
                        )

                    df["SalesTimestampUTC"] = converted_ts

                if df.empty:
                    raise ValueError("Excel file contains no records")

                required_key = (
                    "SalesTransactionID" if "pharmacy" in table_name
                    else "HospitalDemandRecordID"
                )

                if required_key not in df.columns:
                    raise ValueError(f"Missing required key: {required_key}")

                cur.execute("""
                    INSERT INTO analytics.batch_ingestion_log
                    (source_file, start_time, end_time, duration_seconds,
                     rows_processed, batch_status)
                    VALUES (%s, %s, %s, 0, 0, 'RUNNING')
                    RETURNING batch_id
                """, (source_file, start_time, datetime.now()))

                batch_id = cur.fetchone()[0]

                columns = data_columns + [
                    "source_file", "batch_id", "ingested_at"
                ]

                records = []
                for row in df.itertuples(index=False, name=None):
                    values = [
                        None if pd.isna(v) else (
                            v.to_pydatetime() if isinstance(v, pd.Timestamp) else
                            v.item() if hasattr(v, "item") else v
                        )
                        for v in row
                    ]
                    records.append(tuple(values) + (
                        source_file, batch_id, datetime.now()
                    ))

                insert_query = sql.SQL("INSERT INTO {}.{} ({}) VALUES %s").format(
                    sql.Identifier("ods"),
                    sql.Identifier(table_name),
                    sql.SQL(", ").join(map(sql.Identifier, columns))
                )

                execute_values(cur, insert_query.as_string(conn), records)
                rows_processed = len(records)

                duration = time.perf_counter() - clock

                cur.execute("""
                    UPDATE analytics.batch_ingestion_log
                    SET end_time=%s, duration_seconds=%s,
                        rows_processed=%s, batch_status='SUCCESS'
                    WHERE batch_id=%s
                """, (
                    datetime.now(), round(duration, 2),
                    rows_processed, batch_id
                ))

            conn.commit()

        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        shutil.move(str(file_path), str(PROCESSED / source_file))
        print(f"SUCCESS: {source_file} - {rows_processed} rows")

    except Exception as exc:
        duration = time.perf_counter() - clock
        try:
            log_batch(
                source_file, start_time, duration,
                rows_processed, "FAILED", str(exc)
            )
        except Exception as log_error:
            print(f"Batch logging error: {log_error}")

        if file_path.exists():
            shutil.move(str(file_path), str(FAILED / source_file))

        print(f"FAILED: {source_file} - {exc}")


def watch_inbox():
    for folder in (INBOX, PROCESSED, FAILED):
        folder.mkdir(parents=True, exist_ok=True)

    print("Excel file watcher started")

    while True:
        for file_path in sorted(INBOX.glob("*.xlsx")):
            process_excel(file_path)

        time.sleep(5)


if __name__ == "__main__":
    watch_inbox()
