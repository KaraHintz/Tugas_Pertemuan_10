"""
SC-DATA Pipeline – Schema & Configuration Constants
=====================================================
Centralises ALL schema definitions, validation rules,
and application-wide constants.  Nothing here imports
from the rest of the application, making this module a
true zero-dependency configuration layer.
"""

from typing import Dict, List, Optional

# ---------------------------------------------------------------------------
# Application meta
# ---------------------------------------------------------------------------
APP_TITLE: str = "SC-DATA · Smart Campus ETL Pipeline"
APP_VERSION: str = "1.0.0"
DB_FILE: str = "sc_data.duckdb"

# ---------------------------------------------------------------------------
# Schema registry
# Each entry:
#   "required_columns"  – must ALL be present for the pipeline to proceed
#   "primary_key"       – single PK column; rows with null/empty PK are dropped
#   "numeric_columns"   – nulls filled with 0
#   "text_columns"      – nulls filled with 'UNKNOWN'
#   "id_columns"        – stripped, uppercased string IDs
#   "name_columns"      – title-cased human-readable text
# ---------------------------------------------------------------------------
SCHEMA_REGISTRY: Dict[str, Dict] = {
    "mahasiswa": {
        "required_columns": ["nim", "nama", "email", "id_prodi"],
        "primary_key": "nim",
        "numeric_columns": [],
        "text_columns": ["email", "id_prodi"],
        "id_columns": ["nim"],
        "name_columns": ["nama"],
    },
    "dosen": {
        "required_columns": ["nidn", "nama", "email"],
        "primary_key": "nidn",
        "numeric_columns": [],
        "text_columns": ["email"],
        "id_columns": ["nidn"],
        "name_columns": ["nama"],
    },
    "mata_kuliah": {
        "required_columns": ["kode_mk", "nama_mk", "sks"],
        "primary_key": "kode_mk",
        "numeric_columns": ["sks"],
        "text_columns": [],
        "id_columns": ["kode_mk"],
        "name_columns": ["nama_mk"],
    },
    "krs": {
        "required_columns": ["id_krs", "nim", "kode_mk", "semester"],
        "primary_key": "id_krs",
        "numeric_columns": [],
        "text_columns": ["semester"],
        "id_columns": ["id_krs", "nim", "kode_mk"],
        "name_columns": [],
    },
    "nilai": {
        "required_columns": ["id_nilai", "id_krs", "komponen_nilai", "nilai_angka"],
        "primary_key": "id_nilai",
        "numeric_columns": ["nilai_angka"],
        "text_columns": ["komponen_nilai"],
        "id_columns": ["id_nilai", "id_krs"],
        "name_columns": [],
    },
    "kehadiran": {
        "required_columns": ["id_absensi", "id_krs", "pertemuan_ke", "status_hadir"],
        "primary_key": "id_absensi",
        "numeric_columns": ["pertemuan_ke"],
        "text_columns": ["status_hadir"],
        "id_columns": ["id_absensi", "id_krs"],
        "name_columns": [],
    },
}

# Ordered list of all supported file names (without extension)
SUPPORTED_FILES: List[str] = list(SCHEMA_REGISTRY.keys())

# Pipeline log table definition (DDL stored here for single source of truth)
PIPELINE_LOG_DDL: str = """
CREATE TABLE IF NOT EXISTS pipeline_log (
    id          INTEGER PRIMARY KEY,
    timestamp   TIMESTAMP NOT NULL,
    file_name   VARCHAR   NOT NULL,
    status      VARCHAR   NOT NULL,
    rows_processed INTEGER,
    rows_failed    INTEGER,
    logs_payload   TEXT
)
"""

# Sequence for pipeline_log.id (DuckDB compatible)
PIPELINE_LOG_SEQ_DDL: str = """
CREATE SEQUENCE IF NOT EXISTS pipeline_log_id_seq START 1
"""

# Status constants
STATUS_SUCCESS: str = "SUCCESS"
STATUS_WARNING: str = "WARNING"
STATUS_FAILED:  str = "FAILED"
