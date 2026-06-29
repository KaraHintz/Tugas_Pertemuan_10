"""
SC-DATA Pipeline – DuckDB Ingestion & Database Layer
=====================================================
This module is the ONLY place that touches DuckDB.
It is completely decoupled from Streamlit and Pandas
business logic.  All public functions accept/return
plain Python types or pandas DataFrames.

Design decisions
----------------
* One persistent DuckDB file (sc_data.duckdb) per deployment.
* All table writes are idempotent:  CREATE OR REPLACE + INSERT.
* The pipeline_log table grows monotonically (append-only audit trail).
* All DB operations are wrapped in try-except to guarantee the caller
  always receives a structured dict rather than an unhandled exception.
"""

from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Dict, Generator, List, Optional

import duckdb
import pandas as pd

from sc_data_pipeline.core.config import (
    DB_FILE,
    PIPELINE_LOG_DDL,
    PIPELINE_LOG_SEQ_DDL,
    STATUS_FAILED,
    STATUS_SUCCESS,
    STATUS_WARNING,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Connection context manager
# ---------------------------------------------------------------------------

@contextmanager
def _get_connection(db_path: str = DB_FILE) -> Generator[duckdb.DuckDBPyConnection, None, None]:
    """
    Yield a DuckDB connection and ensure it is always closed.
    Raises RuntimeError if the connection cannot be established.
    """
    conn: Optional[duckdb.DuckDBPyConnection] = None
    try:
        conn = duckdb.connect(db_path)
        yield conn
    except duckdb.IOException as io_exc:
        logger.error("[DB] Cannot open DuckDB file '%s': %s", db_path, io_exc)
        raise RuntimeError(
            f"Tidak dapat membuka database DuckDB '{db_path}': {io_exc}"
        ) from io_exc
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass  # Best-effort close


# ---------------------------------------------------------------------------
# Database initialisation
# ---------------------------------------------------------------------------

def initialise_database(db_path: str = DB_FILE) -> Dict[str, Any]:
    """
    Create all required infrastructure tables if they do not exist.
    Safe to call multiple times (idempotent).

    Returns
    -------
    dict  {"ok": bool, "message": str}
    """
    try:
        with _get_connection(db_path) as conn:
            conn.execute(PIPELINE_LOG_SEQ_DDL)
            conn.execute(PIPELINE_LOG_DDL)
            logger.info("[DB] Database initialised at '%s'", db_path)
            return {"ok": True, "message": f"Database siap di '{db_path}'."}
    except Exception as exc:
        msg = f"Inisialisasi database gagal: {exc}"
        logger.error("[DB] %s", msg)
        return {"ok": False, "message": msg}


# ---------------------------------------------------------------------------
# Core load operation  (idempotent / atomic)
# ---------------------------------------------------------------------------

def load_dataframe_to_table(
    df: pd.DataFrame,
    table_name: str,
    db_path: str = DB_FILE,
) -> Dict[str, Any]:
    """
    Persist a DataFrame into DuckDB table `table_name`.

    Strategy: CREATE OR REPLACE TABLE … AS SELECT … FROM df
    This is fully atomic and idempotent – re-running the pipeline
    overwrites the previous data without duplication.

    Parameters
    ----------
    df : pd.DataFrame
        Clean, transformed data ready for persistence.
    table_name : str
        Target table name (must match CSV base name).
    db_path : str
        Path to the DuckDB file.

    Returns
    -------
    dict  {"ok": bool, "rows_loaded": int, "message": str}
    """
    rows_loaded = len(df)
    try:
        with _get_connection(db_path) as conn:
            # Register the DataFrame as a temporary view so DuckDB can
            # reference it in a SQL CREATE OR REPLACE statement.
            conn.register("_staging_df", df)
            conn.execute(
                f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM _staging_df"
            )
            conn.unregister("_staging_df")
            logger.info(
                "[LOAD] Table '%s' created/replaced with %d rows.", table_name, rows_loaded
            )
            return {
                "ok": True,
                "rows_loaded": rows_loaded,
                "message": f"Tabel '{table_name}' berhasil dimuat dengan {rows_loaded} baris.",
            }
    except Exception as exc:
        msg = f"Gagal memuat data ke tabel '{table_name}': {exc}"
        logger.error("[LOAD] %s", msg)
        return {"ok": False, "rows_loaded": 0, "message": msg}


# ---------------------------------------------------------------------------
# Pipeline log writer
# ---------------------------------------------------------------------------

def write_pipeline_log(
    file_name: str,
    status: str,
    rows_processed: int,
    rows_failed: int,
    events: List[str],
    db_path: str = DB_FILE,
) -> Dict[str, Any]:
    """
    Append one row to the pipeline_log audit table.

    Parameters
    ----------
    file_name     : str   – source CSV name
    status        : str   – SUCCESS | WARNING | FAILED
    rows_processed: int   – rows successfully written to target table
    rows_failed   : int   – rows dropped during transformation
    events        : list  – list of human-readable event strings
    db_path       : str   – DuckDB file path

    Returns
    -------
    dict  {"ok": bool, "message": str}
    """
    payload_json = json.dumps(events, ensure_ascii=False, indent=2)
    ts = datetime.now()
    try:
        with _get_connection(db_path) as conn:
            conn.execute(
                """
                INSERT INTO pipeline_log
                    (id, timestamp, file_name, status,
                     rows_processed, rows_failed, logs_payload)
                VALUES (
                    nextval('pipeline_log_id_seq'),
                    ?, ?, ?, ?, ?, ?
                )
                """,
                [ts, file_name, status, rows_processed, rows_failed, payload_json],
            )
            logger.info(
                "[LOG] Wrote pipeline_log entry for '%s' – %s", file_name, status
            )
            return {"ok": True, "message": "Log ditulis ke pipeline_log."}
    except Exception as exc:
        msg = f"Gagal menulis ke pipeline_log: {exc}"
        logger.error("[LOG] %s", msg)
        return {"ok": False, "message": msg}


# ---------------------------------------------------------------------------
# Monitor / query helpers (read-only)
# ---------------------------------------------------------------------------

def fetch_pipeline_log(
    limit: int = 100,
    db_path: str = DB_FILE,
) -> Dict[str, Any]:
    """
    Return the most recent `limit` rows from pipeline_log,
    ordered newest-first.

    Returns
    -------
    dict  {"ok": bool, "dataframe": pd.DataFrame | None, "message": str}
    """
    try:
        with _get_connection(db_path) as conn:
            df = conn.execute(
                f"""
                SELECT id, timestamp, file_name, status,
                       rows_processed, rows_failed, logs_payload
                FROM   pipeline_log
                ORDER  BY id DESC
                LIMIT  {int(limit)}
                """
            ).df()
            return {"ok": True, "dataframe": df, "message": f"{len(df)} log entries ditemukan."}
    except Exception as exc:
        msg = f"Gagal membaca pipeline_log: {exc}"
        logger.error("[MONITOR] %s", msg)
        return {"ok": False, "dataframe": None, "message": msg}


def fetch_table(
    table_name: str,
    limit: int = 500,
    db_path: str = DB_FILE,
) -> Dict[str, Any]:
    """
    Return up to `limit` rows from an academic data table.

    Returns
    -------
    dict  {"ok": bool, "dataframe": pd.DataFrame | None,
           "total_rows": int, "message": str}
    """
    try:
        with _get_connection(db_path) as conn:
            # Check table exists
            tables = conn.execute("SHOW TABLES").df()
            existing_tables: List[str] = tables["name"].tolist() if not tables.empty else []

            if table_name not in existing_tables:
                return {
                    "ok": False,
                    "dataframe": None,
                    "total_rows": 0,
                    "message": f"Tabel '{table_name}' belum ada di database.",
                }

            total_row_result = conn.execute(
                f"SELECT COUNT(*) as cnt FROM {table_name}"
            ).fetchone()
            total_rows = int(total_row_result[0]) if total_row_result else 0

            df = conn.execute(
                f"SELECT * FROM {table_name} LIMIT {int(limit)}"
            ).df()

            return {
                "ok": True,
                "dataframe": df,
                "total_rows": total_rows,
                "message": (
                    f"Menampilkan {len(df)} dari {total_rows} baris "
                    f"dari tabel '{table_name}'."
                ),
            }
    except Exception as exc:
        msg = f"Gagal membaca tabel '{table_name}': {exc}"
        logger.error("[MONITOR] %s", msg)
        return {"ok": False, "dataframe": None, "total_rows": 0, "message": msg}


def list_database_tables(db_path: str = DB_FILE) -> Dict[str, Any]:
    """
    Return names and row counts of all user tables in the DuckDB file.

    Returns
    -------
    dict  {"ok": bool, "tables": list[dict], "message": str}
    Each item in "tables": {"name": str, "row_count": int}
    """
    try:
        with _get_connection(db_path) as conn:
            tables_df = conn.execute("SHOW TABLES").df()
            if tables_df.empty:
                return {"ok": True, "tables": [], "message": "Database kosong."}

            table_stats: List[Dict[str, Any]] = []
            for tbl in tables_df["name"].tolist():
                try:
                    cnt_result = conn.execute(
                        f"SELECT COUNT(*) FROM {tbl}"
                    ).fetchone()
                    row_count = int(cnt_result[0]) if cnt_result else 0
                except Exception:
                    row_count = -1
                table_stats.append({"name": tbl, "row_count": row_count})

            return {
                "ok": True,
                "tables": table_stats,
                "message": f"{len(table_stats)} tabel ditemukan.",
            }
    except Exception as exc:
        msg = f"Gagal membaca daftar tabel: {exc}"
        logger.error("[MONITOR] %s", msg)
        return {"ok": False, "tables": [], "message": msg}


def get_database_summary(db_path: str = DB_FILE) -> Dict[str, Any]:
    """
    High-level database summary for the dashboard header.

    Returns
    -------
    dict  {"ok": bool, "total_tables": int, "total_rows": int,
           "last_run": str | None, "message": str}
    """
    try:
        tables_result = list_database_tables(db_path)
        total_tables = len(tables_result.get("tables", []))
        total_rows = sum(
            t["row_count"]
            for t in tables_result.get("tables", [])
            if t["row_count"] > 0
        )

        last_run: Optional[str] = None
        with _get_connection(db_path) as conn:
            try:
                result = conn.execute(
                    "SELECT MAX(timestamp) FROM pipeline_log"
                ).fetchone()
                if result and result[0]:
                    last_run = str(result[0])
            except Exception:
                pass  # pipeline_log might not exist yet

        return {
            "ok": True,
            "total_tables": total_tables,
            "total_rows": total_rows,
            "last_run": last_run,
            "message": "Summary berhasil diambil.",
        }
    except Exception as exc:
        msg = f"Gagal membuat database summary: {exc}"
        logger.error("[MONITOR] %s", msg)
        return {
            "ok": False,
            "total_tables": 0,
            "total_rows": 0,
            "last_run": None,
            "message": msg,
        }
