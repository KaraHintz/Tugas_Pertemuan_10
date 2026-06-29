"""
SC-DATA Pipeline – Validation & Transformation Engine
======================================================
Pure-Pandas transformation layer.  This module has NO
knowledge of Streamlit, DuckDB, or the UI layer.
All functions are deterministic, side-effect-free, and
fully type-hinted.

Pipeline contract
-----------------
Each public function returns a dict with at minimum:
    {
        "dataframe": pd.DataFrame | None,
        "status":    str,          # SUCCESS | WARNING | FAILED
        "events":    list[str],    # human-readable log lines
        "rows_in":   int,
        "rows_out":  int,
        "rows_dropped": int,
    }
"""

from __future__ import annotations

import io
import logging
import re
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from sc_data_pipeline.core.config import (
    SCHEMA_REGISTRY,
    STATUS_FAILED,
    STATUS_SUCCESS,
    STATUS_WARNING,
)

# ---------------------------------------------------------------------------
# Module-level logger (no Streamlit dependency)
# ---------------------------------------------------------------------------
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _make_result(
    df: Optional[pd.DataFrame],
    status: str,
    events: List[str],
    rows_in: int,
    rows_out: int,
    rows_dropped: int,
) -> Dict[str, Any]:
    """Construct the canonical pipeline result envelope."""
    return {
        "dataframe": df,
        "status": status,
        "events": events,
        "rows_in": rows_in,
        "rows_out": rows_out,
        "rows_dropped": rows_dropped,
    }


def _normalize_column_names(df: pd.DataFrame) -> pd.DataFrame:
    """
    Lowercase & strip all column names so schema matching is
    resilient to trivial formatting differences in uploaded files.
    """
    df.columns = [str(c).strip().lower() for c in df.columns]
    return df


def _clean_id_column(series: pd.Series) -> pd.Series:
    """
    Standardise an ID column:
    1. Cast to string.
    2. Strip surrounding whitespace.
    3. Remove any non-alphanumeric characters (keeps hyphens/underscores).
    4. Uppercase.
    """
    return (
        series.astype(str)
        .str.strip()
        .str.replace(r"[^\w\-]", "", regex=True)
        .str.upper()
    )


def _clean_name_column(series: pd.Series) -> pd.Series:
    """
    Title-case a human-readable name column after stripping excess whitespace.
    Collapses internal multiple spaces.
    """
    return (
        series.astype(str)
        .str.strip()
        .str.replace(r"\s+", " ", regex=True)
        .str.title()
    )


# ---------------------------------------------------------------------------
# Step 1 – Extract: parse raw bytes → DataFrame
# ---------------------------------------------------------------------------

def extract_csv(
    raw_bytes: bytes,
    file_name: str,
) -> Dict[str, Any]:
    """
    Parse raw CSV bytes into a DataFrame.

    Parameters
    ----------
    raw_bytes : bytes
        The raw content of the uploaded CSV file.
    file_name : str
        Human-readable file name used for logging.

    Returns
    -------
    dict
        Pipeline result envelope.
    """
    events: List[str] = []
    try:
        df = pd.read_csv(
            io.BytesIO(raw_bytes),
            dtype=str,           # read everything as str; types cast later
            keep_default_na=False,
            na_values=["", "NA", "N/A", "NULL", "null", "None", "none"],
            encoding="utf-8-sig",  # handle BOM from Excel exports
        )
        df = _normalize_column_names(df)
        rows_in = len(df)
        events.append(f"Berhasil membaca {rows_in} baris dari '{file_name}'.")
        logger.info("[EXTRACT] %s – %d rows read", file_name, rows_in)
        return _make_result(df, STATUS_SUCCESS, events, rows_in, rows_in, 0)
    except UnicodeDecodeError:
        # Fallback to latin-1 for legacy files
        try:
            df = pd.read_csv(
                io.BytesIO(raw_bytes),
                dtype=str,
                keep_default_na=False,
                na_values=["", "NA", "N/A", "NULL", "null", "None", "none"],
                encoding="latin-1",
            )
            df = _normalize_column_names(df)
            rows_in = len(df)
            events.append(
                f"File '{file_name}' menggunakan encoding latin-1 (fallback). "
                f"Berhasil membaca {rows_in} baris."
            )
            return _make_result(df, STATUS_WARNING, events, rows_in, rows_in, 0)
        except Exception as inner_exc:
            msg = f"Gagal mem-parse '{file_name}' setelah fallback encoding: {inner_exc}"
            events.append(msg)
            logger.error("[EXTRACT] %s", msg)
            return _make_result(None, STATUS_FAILED, events, 0, 0, 0)
    except Exception as exc:
        msg = f"Gagal mem-parse '{file_name}': {exc}"
        events.append(msg)
        logger.error("[EXTRACT] %s", msg)
        return _make_result(None, STATUS_FAILED, events, 0, 0, 0)


# ---------------------------------------------------------------------------
# Step 2a – Schema enforcement
# ---------------------------------------------------------------------------

def enforce_schema(
    df: pd.DataFrame,
    table_name: str,
) -> Dict[str, Any]:
    """
    Verify that all required columns are present.

    Failure mode: if required columns are missing the pipeline for
    this file is hard-failed (STATUS_FAILED).  Other files are unaffected.

    Returns
    -------
    dict
        Pipeline result envelope.
    """
    events: List[str] = []
    schema = SCHEMA_REGISTRY.get(table_name)

    if schema is None:
        msg = f"Tabel '{table_name}' tidak ditemukan dalam schema registry."
        events.append(msg)
        return _make_result(None, STATUS_FAILED, events, len(df), 0, len(df))

    required: List[str] = schema["required_columns"]
    existing: List[str] = list(df.columns)
    missing: List[str] = [c for c in required if c not in existing]

    if missing:
        msg = (
            f"Schema mismatch pada '{table_name}': "
            f"kolom yang hilang = {missing}. Pipeline file ini dihentikan."
        )
        events.append(msg)
        logger.error("[SCHEMA] %s", msg)
        return _make_result(None, STATUS_FAILED, events, len(df), 0, len(df))

    extra: List[str] = [c for c in existing if c not in required]
    if extra:
        events.append(
            f"Kolom tambahan ditemukan dan akan dipertahankan: {extra}."
        )

    events.append(
        f"Schema '{table_name}' valid. Semua {len(required)} kolom wajib tersedia."
    )
    return _make_result(df, STATUS_SUCCESS, events, len(df), len(df), 0)


# ---------------------------------------------------------------------------
# Step 2b – Structural integrity checks (null handling)
# ---------------------------------------------------------------------------

def check_structural_integrity(
    df: pd.DataFrame,
    table_name: str,
) -> Dict[str, Any]:
    """
    Enforce null-handling rules:

    1. Rows where the PRIMARY KEY is null/empty → DROP (critical data loss).
    2. Rows where a numeric column is null       → FILL with 0.
    3. Rows where a text column is null          → FILL with 'UNKNOWN'.

    Returns
    -------
    dict
        Pipeline result envelope with amended DataFrame.
    """
    events: List[str] = []
    schema = SCHEMA_REGISTRY[table_name]
    rows_in = len(df)

    # --- 1. Drop rows with empty primary key ---
    pk: str = schema["primary_key"]
    null_pk_mask = df[pk].isna() | (df[pk].astype(str).str.strip() == "")
    n_pk_dropped = int(null_pk_mask.sum())
    if n_pk_dropped > 0:
        df = df[~null_pk_mask].copy()
        events.append(
            f"Menghapus {n_pk_dropped} baris karena primary key '{pk}' kosong."
        )
        logger.warning(
            "[INTEGRITY] %s – dropped %d rows with null PK", table_name, n_pk_dropped
        )

    # --- 2. Fill numeric nulls with 0 ---
    numeric_cols: List[str] = schema["numeric_columns"]
    for col in numeric_cols:
        if col in df.columns:
            null_count = int(df[col].isna().sum())
            if null_count > 0:
                df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
                events.append(
                    f"Mengisi {null_count} nilai kosong di kolom numerik '{col}' dengan 0."
                )
            else:
                # Still coerce to numeric even if no nulls
                df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    # --- 3. Fill text nulls with 'UNKNOWN' ---
    text_cols: List[str] = schema["text_columns"]
    for col in text_cols:
        if col in df.columns:
            null_count = int(df[col].isna().sum())
            if null_count > 0:
                df[col] = df[col].fillna("UNKNOWN")
                events.append(
                    f"Mengisi {null_count} nilai kosong di kolom teks '{col}' dengan 'UNKNOWN'."
                )

    rows_out = len(df)
    rows_dropped = rows_in - rows_out

    if not events:
        events.append("Tidak ada masalah integritas yang ditemukan.")

    status = STATUS_WARNING if n_pk_dropped > 0 else STATUS_SUCCESS
    return _make_result(df, status, events, rows_in, rows_out, rows_dropped)


# ---------------------------------------------------------------------------
# Step 2c – Deduplication
# ---------------------------------------------------------------------------

def deduplicate(
    df: pd.DataFrame,
    table_name: str,
) -> Dict[str, Any]:
    """
    Remove completely identical rows and record the count removed.

    Returns
    -------
    dict
        Pipeline result envelope.
    """
    events: List[str] = []
    rows_in = len(df)

    df_deduped = df.drop_duplicates()
    n_dropped = rows_in - len(df_deduped)

    if n_dropped > 0:
        events.append(
            f"Menghapus {n_dropped} baris duplikat identik dari '{table_name}'."
        )
        logger.info("[DEDUP] %s – removed %d duplicates", table_name, n_dropped)
    else:
        events.append("Tidak ada baris duplikat yang ditemukan.")

    return _make_result(
        df_deduped, STATUS_SUCCESS, events, rows_in, len(df_deduped), n_dropped
    )


# ---------------------------------------------------------------------------
# Step 2d – Data standardisation
# ---------------------------------------------------------------------------

def standardise_data(
    df: pd.DataFrame,
    table_name: str,
) -> Dict[str, Any]:
    """
    Apply column-level standardisation rules:
    - ID columns   → clean_id  (strip, alphanum-only, UPPER)
    - Name columns → title_case (strip, collapse spaces, Title Case)

    Returns
    -------
    dict
        Pipeline result envelope.
    """
    events: List[str] = []
    schema = SCHEMA_REGISTRY[table_name]
    rows_in = len(df)
    df = df.copy()  # prevent SettingWithCopyWarning on sliced DataFrames
    id_cols: List[str] = schema["id_columns"]
    name_cols: List[str] = schema["name_columns"]

    for col in id_cols:
        if col in df.columns:
            df[col] = _clean_id_column(df[col])
            events.append(f"Standardisasi ID: kolom '{col}' → strip, uppercase, alphanum-only.")

    for col in name_cols:
        if col in df.columns:
            df[col] = _clean_name_column(df[col])
            events.append(f"Standardisasi Nama: kolom '{col}' → Title Case.")

    if not events:
        events.append("Tidak ada kolom ID/Nama yang memerlukan standardisasi.")

    return _make_result(df, STATUS_SUCCESS, events, rows_in, len(df), 0)


# ---------------------------------------------------------------------------
# Master transform orchestrator
# ---------------------------------------------------------------------------

def run_transform_pipeline(
    raw_bytes: bytes,
    file_name: str,
    table_name: str,
) -> Dict[str, Any]:
    """
    Orchestrate the full Extract → Validate → Clean → Standardise pipeline
    for a single CSV file.

    This function is the single entry-point called by the UI/ingestion layer.
    It is deliberately NOT coupled to Streamlit or DuckDB.

    Parameters
    ----------
    raw_bytes : bytes
        Raw CSV content.
    file_name : str
        Display name (e.g. 'mahasiswa.csv').
    table_name : str
        Logical table name (e.g. 'mahasiswa').

    Returns
    -------
    dict
        Aggregated pipeline result envelope:
        {
            "dataframe": pd.DataFrame | None,
            "status":    str,
            "events":    list[str],   # all events from every stage
            "rows_in":   int,
            "rows_out":  int,
            "rows_dropped": int,
        }
    """
    all_events: List[str] = []
    cumulative_dropped: int = 0

    # ── STAGE 1: Extract ────────────────────────────────────────────────────
    all_events.append("──── [STAGE 1 / EXTRACT] ────")
    extract_result = extract_csv(raw_bytes, file_name)
    all_events.extend(extract_result["events"])

    if extract_result["status"] == STATUS_FAILED or extract_result["dataframe"] is None:
        return _make_result(
            None,
            STATUS_FAILED,
            all_events,
            extract_result["rows_in"],
            0,
            extract_result["rows_in"],
        )

    df = extract_result["dataframe"]
    rows_in_total = extract_result["rows_in"]

    # ── STAGE 2: Schema enforcement ─────────────────────────────────────────
    all_events.append("──── [STAGE 2 / SCHEMA ENFORCEMENT] ────")
    schema_result = enforce_schema(df, table_name)
    all_events.extend(schema_result["events"])

    if schema_result["status"] == STATUS_FAILED or schema_result["dataframe"] is None:
        return _make_result(
            None,
            STATUS_FAILED,
            all_events,
            rows_in_total,
            0,
            rows_in_total,
        )

    df = schema_result["dataframe"]

    # ── STAGE 3: Structural integrity ───────────────────────────────────────
    all_events.append("──── [STAGE 3 / STRUCTURAL INTEGRITY] ────")
    integrity_result = check_structural_integrity(df, table_name)
    all_events.extend(integrity_result["events"])
    cumulative_dropped += integrity_result["rows_dropped"]

    if integrity_result["dataframe"] is None:
        return _make_result(
            None, STATUS_FAILED, all_events, rows_in_total, 0, rows_in_total
        )

    df = integrity_result["dataframe"]

    # ── STAGE 4: Deduplication ──────────────────────────────────────────────
    all_events.append("──── [STAGE 4 / DEDUPLICATION] ────")
    dedup_result = deduplicate(df, table_name)
    all_events.extend(dedup_result["events"])
    cumulative_dropped += dedup_result["rows_dropped"]
    df = dedup_result["dataframe"]

    # ── STAGE 5: Standardisation ────────────────────────────────────────────
    all_events.append("──── [STAGE 5 / STANDARDISATION] ────")
    std_result = standardise_data(df, table_name)
    all_events.extend(std_result["events"])
    df = std_result["dataframe"]

    # ── Determine overall status ─────────────────────────────────────────────
    has_warnings = (
        integrity_result["status"] == STATUS_WARNING
        or extract_result["status"] == STATUS_WARNING
    )
    overall_status = STATUS_WARNING if has_warnings else STATUS_SUCCESS
    rows_out = len(df)

    all_events.append(
        f"──── [PIPELINE SELESAI] {rows_out} baris siap di-load "
        f"({cumulative_dropped} baris dihapus secara total). ────"
    )

    return _make_result(
        df,
        overall_status,
        all_events,
        rows_in_total,
        rows_out,
        cumulative_dropped,
    )
