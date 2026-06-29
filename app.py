"""
SC-DATA · Smart Campus ETL Pipeline
=====================================
Main Streamlit Application – UI Layer ONLY.

This module is strictly responsible for:
1. Rendering the Streamlit interface.
2. Managing st.session_state (file uploads, pipeline results).
3. Orchestrating calls to the transformer and database layers.
4. Displaying metrics, progress, and logs.

It contains ZERO business logic – all data processing is
delegated to:
  • sc_data_pipeline.core.transformer  (Pandas engine)
  • sc_data_pipeline.data.database     (DuckDB layer)
"""

from __future__ import annotations

import logging
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import streamlit as st

# ---------------------------------------------------------------------------
# Path bootstrap (allows running from project root without install)
# ---------------------------------------------------------------------------
_ROOT = Path(__file__).parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from sc_data_pipeline.core.config import (
    APP_TITLE,
    APP_VERSION,
    DB_FILE,
    SCHEMA_REGISTRY,
    STATUS_FAILED,
    STATUS_SUCCESS,
    STATUS_WARNING,
    SUPPORTED_FILES,
)
from sc_data_pipeline.core.transformer import run_transform_pipeline
from sc_data_pipeline.data.database import (
    fetch_pipeline_log,
    fetch_table,
    get_database_summary,
    initialise_database,
    list_database_tables,
    load_dataframe_to_table,
    write_pipeline_log,
)

# ---------------------------------------------------------------------------
# Logging configuration
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Streamlit page configuration  (must be FIRST st call)
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title=APP_TITLE,
    page_icon="🏛️",
    layout="wide",
    initial_sidebar_state="expanded",
)


# ---------------------------------------------------------------------------
# Custom CSS – premium dark-mode glassmorphism design
# ---------------------------------------------------------------------------
def _inject_styles() -> None:
    st.markdown(
        """
        <style>
        /* ── Google Font ── */
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&family=JetBrains+Mono:wght@400;500&display=swap');

        /* ── Root variables ── */
        :root {
            --bg-primary:    #0a0e1a;
            --bg-secondary:  #0f1528;
            --bg-card:       rgba(255,255,255,0.04);
            --bg-card-hover: rgba(255,255,255,0.07);
            --border:        rgba(255,255,255,0.08);
            --border-accent: rgba(99,179,237,0.35);
            --accent-blue:   #63b3ed;
            --accent-cyan:   #4fd1c5;
            --accent-purple: #9f7aea;
            --accent-green:  #48bb78;
            --accent-amber:  #f6ad55;
            --accent-red:    #fc8181;
            --text-primary:  #e2e8f0;
            --text-secondary:#94a3b8;
            --text-muted:    #64748b;
            --success-glow:  0 0 20px rgba(72,187,120,0.3);
            --warning-glow:  0 0 20px rgba(246,173,85,0.3);
            --error-glow:    0 0 20px rgba(252,129,129,0.3);
            --blue-glow:     0 0 30px rgba(99,179,237,0.2);
        }

        /* ── Global reset ── */
        html, body, [class*="css"] {
            font-family: 'Inter', sans-serif !important;
            background-color: var(--bg-primary) !important;
            color: var(--text-primary) !important;
        }

        /* ── Main app area ── */
        .main .block-container {
            background: var(--bg-primary);
            padding-top: 2rem;
            padding-bottom: 4rem;
            max-width: 1400px;
        }

        /* ── Sidebar ── */
        section[data-testid="stSidebar"] {
            background: var(--bg-secondary) !important;
            border-right: 1px solid var(--border) !important;
        }
        section[data-testid="stSidebar"] .block-container {
            padding: 1.5rem 1rem;
        }

        /* ── Hero header ── */
        .sc-hero {
            background: linear-gradient(135deg,
                rgba(99,179,237,0.12) 0%,
                rgba(159,122,234,0.10) 50%,
                rgba(79,209,197,0.08) 100%);
            border: 1px solid var(--border-accent);
            border-radius: 20px;
            padding: 2.5rem 3rem;
            margin-bottom: 2rem;
            position: relative;
            overflow: hidden;
            backdrop-filter: blur(20px);
        }
        .sc-hero::before {
            content: '';
            position: absolute;
            top: -60%;
            right: -10%;
            width: 400px;
            height: 400px;
            background: radial-gradient(circle,
                rgba(99,179,237,0.15) 0%,
                transparent 70%);
            border-radius: 50%;
            pointer-events: none;
        }
        .sc-hero-title {
            font-size: 2.4rem;
            font-weight: 800;
            background: linear-gradient(90deg, #63b3ed, #9f7aea, #4fd1c5);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
            background-clip: text;
            margin: 0 0 0.5rem 0;
            line-height: 1.2;
        }
        .sc-hero-subtitle {
            color: var(--text-secondary);
            font-size: 1rem;
            font-weight: 400;
            margin: 0;
        }
        .sc-version-badge {
            display: inline-block;
            background: rgba(99,179,237,0.15);
            border: 1px solid rgba(99,179,237,0.3);
            color: var(--accent-blue);
            font-size: 0.7rem;
            font-weight: 600;
            padding: 0.2rem 0.6rem;
            border-radius: 20px;
            margin-top: 0.8rem;
            font-family: 'JetBrains Mono', monospace;
            letter-spacing: 0.05em;
        }

        /* ── Glass cards ── */
        .glass-card {
            background: var(--bg-card);
            border: 1px solid var(--border);
            border-radius: 16px;
            padding: 1.5rem;
            backdrop-filter: blur(10px);
            transition: all 0.2s ease;
        }
        .glass-card:hover {
            background: var(--bg-card-hover);
            border-color: var(--border-accent);
            box-shadow: var(--blue-glow);
        }
        .card-title {
            font-size: 0.75rem;
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 0.1em;
            color: var(--text-muted);
            margin-bottom: 0.5rem;
        }
        .card-value {
            font-size: 2rem;
            font-weight: 800;
            color: var(--text-primary);
            line-height: 1;
        }

        /* ── Metric override ── */
        div[data-testid="metric-container"] {
            background: var(--bg-card) !important;
            border: 1px solid var(--border) !important;
            border-radius: 12px !important;
            padding: 1rem 1.2rem !important;
            backdrop-filter: blur(10px);
        }
        div[data-testid="metric-container"] label {
            color: var(--text-secondary) !important;
            font-size: 0.8rem !important;
            font-weight: 500 !important;
            text-transform: uppercase;
            letter-spacing: 0.05em;
        }
        div[data-testid="metric-container"] [data-testid="stMetricValue"] {
            color: var(--accent-blue) !important;
            font-size: 1.8rem !important;
            font-weight: 800 !important;
        }

        /* ── Tab styling ── */
        div[data-testid="stTabs"] [role="tablist"] {
            background: var(--bg-secondary) !important;
            border-radius: 12px !important;
            padding: 0.25rem !important;
            gap: 0.25rem !important;
            border: 1px solid var(--border) !important;
        }
        div[data-testid="stTabs"] button[role="tab"] {
            border-radius: 8px !important;
            font-weight: 600 !important;
            font-size: 0.85rem !important;
            color: var(--text-secondary) !important;
            padding: 0.6rem 1.2rem !important;
            transition: all 0.2s ease !important;
        }
        div[data-testid="stTabs"] button[role="tab"][aria-selected="true"] {
            background: linear-gradient(135deg,
                rgba(99,179,237,0.25), rgba(159,122,234,0.2)) !important;
            color: var(--accent-blue) !important;
            border: 1px solid rgba(99,179,237,0.3) !important;
        }

        /* ── File uploader ── */
        div[data-testid="stFileUploader"] {
            border: 2px dashed var(--border-accent) !important;
            border-radius: 12px !important;
            background: rgba(99,179,237,0.04) !important;
            padding: 0.5rem !important;
            transition: border-color 0.2s ease;
        }
        div[data-testid="stFileUploader"]:hover {
            border-color: var(--accent-blue) !important;
            background: rgba(99,179,237,0.07) !important;
        }

        /* ── Progress bar ── */
        div[data-testid="stProgress"] > div {
            background: rgba(255,255,255,0.06) !important;
            border-radius: 99px !important;
            overflow: hidden;
        }
        div[data-testid="stProgress"] > div > div {
            background: linear-gradient(90deg, #63b3ed, #9f7aea) !important;
            border-radius: 99px !important;
            transition: width 0.4s ease !important;
        }

        /* ── Alert boxes ── */
        div[data-testid="stAlert"] {
            border-radius: 12px !important;
            border-left-width: 4px !important;
        }

        /* ── DataFrames ── */
        div[data-testid="stDataFrame"] {
            border: 1px solid var(--border) !important;
            border-radius: 12px !important;
            overflow: hidden !important;
        }

        /* ── Divider ── */
        hr {
            border-color: var(--border) !important;
            margin: 2rem 0 !important;
        }

        /* ── File status pills ── */
        .file-status-pill {
            display: inline-flex;
            align-items: center;
            gap: 0.4rem;
            padding: 0.3rem 0.8rem;
            border-radius: 999px;
            font-size: 0.78rem;
            font-weight: 600;
            margin: 0.2rem 0.2rem 0.2rem 0;
        }
        .pill-success {
            background: rgba(72,187,120,0.15);
            border: 1px solid rgba(72,187,120,0.3);
            color: #48bb78;
        }
        .pill-warning {
            background: rgba(246,173,85,0.15);
            border: 1px solid rgba(246,173,85,0.3);
            color: #f6ad55;
        }
        .pill-failed {
            background: rgba(252,129,129,0.15);
            border: 1px solid rgba(252,129,129,0.3);
            color: #fc8181;
        }
        .pill-pending {
            background: rgba(148,163,184,0.1);
            border: 1px solid rgba(148,163,184,0.2);
            color: #94a3b8;
        }

        /* ── Log viewer ── */
        .log-container {
            background: #050810;
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 1.2rem 1.5rem;
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.78rem;
            line-height: 1.8;
            max-height: 400px;
            overflow-y: auto;
        }
        .log-line-success { color: #48bb78; }
        .log-line-warning { color: #f6ad55; }
        .log-line-error   { color: #fc8181; }
        .log-line-info    { color: #94a3b8; }
        .log-line-stage   { color: #63b3ed; font-weight: 600; }

        /* ── Section label ── */
        .section-label {
            font-size: 0.7rem;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.12em;
            color: var(--text-muted);
            margin-bottom: 1rem;
            display: flex;
            align-items: center;
            gap: 0.5rem;
        }
        .section-label::after {
            content: '';
            flex: 1;
            height: 1px;
            background: var(--border);
        }

        /* ── Sidebar schema pill ── */
        .schema-pill {
            background: rgba(99,179,237,0.08);
            border: 1px solid rgba(99,179,237,0.15);
            border-radius: 8px;
            padding: 0.6rem 0.9rem;
            margin-bottom: 0.5rem;
        }
        .schema-pill-name {
            font-size: 0.85rem;
            font-weight: 600;
            color: var(--accent-blue);
        }
        .schema-pill-cols {
            font-size: 0.7rem;
            color: var(--text-muted);
            font-family: 'JetBrains Mono', monospace;
            margin-top: 0.2rem;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# Session state bootstrap
# ---------------------------------------------------------------------------

def _init_session_state() -> None:
    """
    Initialise all required session state keys exactly once.
    Called at app startup to prevent KeyError on any re-run.
    """
    defaults: Dict[str, Any] = {
        # Dict[str, bytes]  keyed by table_name
        "uploaded_files": {},
        # Dict[str, Dict]   result envelopes from run_transform_pipeline
        "pipeline_results": {},
        # Dict[str, Dict]   result envelopes from load_dataframe_to_table
        "load_results": {},
        # bool
        "pipeline_ran": False,
        # float – epoch time at last pipeline run
        "last_run_ts": 0.0,
        # float – total elapsed ms for last run
        "last_elapsed_ms": 0.0,
        # DB init result
        "db_init": None,
    }
    for key, val in defaults.items():
        if key not in st.session_state:
            st.session_state[key] = val


# ---------------------------------------------------------------------------
# UI: Sidebar
# ---------------------------------------------------------------------------

def _render_sidebar() -> None:
    """Render the persistent sidebar: branding, schema reference, DB info."""
    with st.sidebar:
        st.markdown(
            """
            <div style="text-align:center;margin-bottom:1.5rem;">
                <div style="font-size:2.5rem;margin-bottom:0.3rem;">🏛️</div>
                <div style="font-size:1.1rem;font-weight:800;
                     background:linear-gradient(90deg,#63b3ed,#9f7aea);
                     -webkit-background-clip:text;-webkit-text-fill-color:transparent;
                     background-clip:text;">SC-DATA</div>
                <div style="font-size:0.7rem;color:#64748b;margin-top:0.2rem;">
                    ETL Pipeline · v""" + APP_VERSION + """</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

        st.markdown('<div class="section-label">📋 Schema Registry</div>', unsafe_allow_html=True)

        for tbl, schema in SCHEMA_REGISTRY.items():
            pk = schema["primary_key"]
            cols = schema["required_columns"]
            cols_display = ", ".join(cols)
            st.markdown(
                f"""
                <div class="schema-pill">
                    <div class="schema-pill-name">📄 {tbl}.csv</div>
                    <div class="schema-pill-cols">PK: {pk}<br>{cols_display}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

        st.markdown("<br>", unsafe_allow_html=True)
        st.markdown('<div class="section-label">🗄️ Database</div>', unsafe_allow_html=True)

        db_path = Path(DB_FILE)
        if db_path.exists():
            size_kb = db_path.stat().st_size / 1024
            st.markdown(
                f"""
                <div class="glass-card" style="padding:1rem;">
                    <div style="font-size:0.7rem;color:#64748b;font-weight:600;
                         text-transform:uppercase;letter-spacing:0.08em;">
                        {DB_FILE}</div>
                    <div style="font-size:1.2rem;font-weight:800;color:#63b3ed;
                         margin-top:0.3rem;">{size_kb:.1f} KB</div>
                    <div style="font-size:0.7rem;color:#48bb78;margin-top:0.2rem;">
                        ● Connected</div>
                </div>
                """,
                unsafe_allow_html=True,
            )
        else:
            st.markdown(
                """
                <div class="glass-card" style="padding:1rem;">
                    <div style="font-size:0.7rem;color:#64748b;">
                        Database belum dibuat</div>
                    <div style="font-size:0.7rem;color:#f6ad55;margin-top:0.2rem;">
                        ○ Belum diinisialisasi</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

        # Upload status summary
        st.markdown("<br>", unsafe_allow_html=True)
        st.markdown('<div class="section-label">📁 File Status</div>', unsafe_allow_html=True)

        uploaded = st.session_state.uploaded_files
        pipeline_results = st.session_state.pipeline_results

        for tbl in SUPPORTED_FILES:
            if tbl in pipeline_results:
                res = pipeline_results[tbl]
                status = res["status"]
                if status == STATUS_SUCCESS:
                    pill_cls = "pill-success"
                    icon = "✅"
                elif status == STATUS_WARNING:
                    pill_cls = "pill-warning"
                    icon = "⚠️"
                else:
                    pill_cls = "pill-failed"
                    icon = "❌"
                rows = res.get("rows_out", 0)
                st.markdown(
                    f'<div class="file-status-pill {pill_cls}">'
                    f'{icon} {tbl} ({rows} rows)</div>',
                    unsafe_allow_html=True,
                )
            elif tbl in uploaded:
                st.markdown(
                    f'<div class="file-status-pill pill-pending">📤 {tbl} (queued)</div>',
                    unsafe_allow_html=True,
                )
            else:
                st.markdown(
                    f'<div class="file-status-pill pill-pending">○ {tbl}</div>',
                    unsafe_allow_html=True,
                )


# ---------------------------------------------------------------------------
# UI: Hero header
# ---------------------------------------------------------------------------

def _render_hero() -> None:
    st.markdown(
        f"""
        <div class="sc-hero">
            <div class="sc-hero-title">🏛️ SC-DATA Pipeline</div>
            <div class="sc-hero-subtitle">
                Smart Campus Data & AI Assistant · ETL Ingestion Engine
            </div>
            <div class="sc-version-badge">v{APP_VERSION} · DuckDB · Pandas · Streamlit</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# UI: Tab 1 – Pipeline Ingestion
# ---------------------------------------------------------------------------

def _render_upload_section() -> None:
    """Multi-file upload widget with session-state persistence."""
    st.markdown(
        '<div class="section-label">📤 Upload File CSV Akademik</div>',
        unsafe_allow_html=True,
    )

    uploaded_objs = st.file_uploader(
        label="Pilih satu atau lebih file CSV (dapat memilih beberapa sekaligus)",
        type=["csv"],
        accept_multiple_files=True,
        key="file_uploader_widget",
        help="Upload file: mahasiswa, dosen, mata_kuliah, krs, nilai, kehadiran",
    )

    if uploaded_objs:
        newly_added: List[str] = []
        for uf in uploaded_objs:
            # Derive table name from file name (strip extension, lowercase)
            raw_name = Path(uf.name).stem.lower().strip()

            # Find closest matching table name
            matched_table: Optional[str] = None
            if raw_name in SCHEMA_REGISTRY:
                matched_table = raw_name
            else:
                # Fuzzy: check if any table name is contained in file name
                for tbl in SUPPORTED_FILES:
                    if tbl in raw_name or raw_name in tbl:
                        matched_table = tbl
                        break

            if matched_table is None:
                st.warning(
                    f"⚠️ File **{uf.name}** tidak cocok dengan skema manapun "
                    f"({', '.join(SUPPORTED_FILES)}). Dilewati."
                )
                continue

            file_bytes = uf.read()
            if file_bytes:
                st.session_state.uploaded_files[matched_table] = file_bytes
                newly_added.append(matched_table)
            else:
                st.warning(f"⚠️ File **{uf.name}** kosong. Dilewati.")

        if newly_added:
            st.success(
                f"✅ {len(newly_added)} file berhasil di-cache ke session: "
                f"{', '.join(newly_added)}"
            )

    # Show what is currently buffered
    buffered = st.session_state.uploaded_files
    if buffered:
        st.markdown("<br>", unsafe_allow_html=True)
        st.markdown(
            '<div class="section-label">📦 File Tersimpan di Session</div>',
            unsafe_allow_html=True,
        )
        col_pairs = st.columns(3)
        for idx, (tbl, raw_bytes) in enumerate(buffered.items()):
            with col_pairs[idx % 3]:
                size_kb = len(raw_bytes) / 1024
                st.markdown(
                    f"""
                    <div class="glass-card" style="text-align:center;padding:1rem;">
                        <div style="font-size:1.5rem;">📄</div>
                        <div style="font-weight:700;color:#63b3ed;font-size:0.9rem;
                             margin-top:0.3rem;">{tbl}.csv</div>
                        <div style="font-size:0.7rem;color:#64748b;margin-top:0.2rem;">
                            {size_kb:.1f} KB tersimpan</div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )


def _render_pipeline_controls() -> None:
    """Run / Clear pipeline control buttons."""
    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown(
        '<div class="section-label">⚙️ Pipeline Control</div>',
        unsafe_allow_html=True,
    )

    col_run, col_clear, col_spacer = st.columns([2, 1, 4])

    with col_run:
        run_disabled = len(st.session_state.uploaded_files) == 0
        if st.button(
            "🚀 Jalankan Pipeline ETL",
            disabled=run_disabled,
            type="primary",
            use_container_width=True,
            key="btn_run_pipeline",
        ):
            _execute_full_pipeline()

    with col_clear:
        if st.button(
            "🗑️ Reset",
            use_container_width=True,
            key="btn_clear",
            help="Hapus semua file dan hasil pipeline dari session",
        ):
            st.session_state.uploaded_files = {}
            st.session_state.pipeline_results = {}
            st.session_state.load_results = {}
            st.session_state.pipeline_ran = False
            st.session_state.last_elapsed_ms = 0.0
            st.rerun()

    if run_disabled:
        st.info("ℹ️ Upload minimal satu file CSV untuk mengaktifkan pipeline.")


def _execute_full_pipeline() -> None:
    """
    Orchestrate the complete ETL pipeline for all buffered files.
    Uses st.progress + st.empty for live feedback.
    """
    files_to_process = dict(st.session_state.uploaded_files)
    n_files = len(files_to_process)

    if n_files == 0:
        st.error("Tidak ada file yang di-upload. Pipeline dibatalkan.")
        return

    # ── Initialise DB ─────────────────────────────────────────────────────
    db_init = initialise_database(DB_FILE)
    if not db_init["ok"]:
        st.error(f"❌ Gagal inisialisasi database: {db_init['message']}")
        return

    st.session_state.db_init = db_init

    # ── Progress UI ───────────────────────────────────────────────────────
    progress_bar = st.progress(0, text="Memulai pipeline ETL…")
    status_slot = st.empty()

    pipeline_start = time.perf_counter()

    # ── Per-file loop ─────────────────────────────────────────────────────
    all_results: Dict[str, Dict] = {}
    all_load_results: Dict[str, Dict] = {}

    file_list = list(files_to_process.items())

    for idx, (table_name, raw_bytes) in enumerate(file_list):
        file_name = f"{table_name}.csv"
        progress_pct = int((idx / n_files) * 100)
        progress_bar.progress(
            progress_pct,
            text=f"[{idx+1}/{n_files}] Memproses {file_name}…",
        )
        status_slot.info(f"🔄 Menjalankan transform pipeline untuk **{file_name}**…")

        # ── Transform ───────────────────────────────────────────────────
        try:
            t_result = run_transform_pipeline(raw_bytes, file_name, table_name)
        except Exception as exc:
            t_result = {
                "dataframe": None,
                "status": STATUS_FAILED,
                "events": [f"Unhandled exception dalam transform: {exc}"],
                "rows_in": 0,
                "rows_out": 0,
                "rows_dropped": 0,
            }
            logger.exception("[APP] Unhandled exception for %s", file_name)

        all_results[table_name] = t_result

        # ── Load (only if transform succeeded or warned) ─────────────────
        load_result: Dict[str, Any] = {
            "ok": False,
            "rows_loaded": 0,
            "message": "Tidak di-load karena transform gagal.",
        }

        if (
            t_result["status"] in (STATUS_SUCCESS, STATUS_WARNING)
            and t_result["dataframe"] is not None
            and len(t_result["dataframe"]) > 0
        ):
            try:
                load_result = load_dataframe_to_table(
                    t_result["dataframe"], table_name, DB_FILE
                )
            except Exception as exc:
                load_result = {
                    "ok": False,
                    "rows_loaded": 0,
                    "message": f"Unhandled load exception: {exc}",
                }
                logger.exception("[APP] Load exception for %s", table_name)

        all_load_results[table_name] = load_result

        # ── Write audit log ─────────────────────────────────────────────
        final_status = t_result["status"]
        if not load_result["ok"] and t_result["status"] != STATUS_FAILED:
            final_status = STATUS_WARNING

        log_events = list(t_result["events"])
        log_events.append(f"[LOAD] {load_result['message']}")

        try:
            write_pipeline_log(
                file_name=file_name,
                status=final_status,
                rows_processed=load_result["rows_loaded"],
                rows_failed=t_result["rows_dropped"],
                events=log_events,
                db_path=DB_FILE,
            )
        except Exception as exc:
            logger.error("[APP] Failed to write pipeline_log: %s", exc)

    # ── Finalise ──────────────────────────────────────────────────────────
    pipeline_end = time.perf_counter()
    elapsed_ms = (pipeline_end - pipeline_start) * 1000

    progress_bar.progress(100, text="✅ Pipeline selesai!")
    status_slot.empty()

    st.session_state.pipeline_results = all_results
    st.session_state.load_results = all_load_results
    st.session_state.pipeline_ran = True
    st.session_state.last_run_ts = time.time()
    st.session_state.last_elapsed_ms = elapsed_ms


def _render_pipeline_results() -> None:
    """Render per-file pipeline result cards after pipeline has run."""
    if not st.session_state.pipeline_ran:
        return

    results = st.session_state.pipeline_results
    load_results = st.session_state.load_results
    elapsed_ms = st.session_state.last_elapsed_ms

    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown(
        '<div class="section-label">📊 Pipeline Execution Results</div>',
        unsafe_allow_html=True,
    )

    # ── Summary metrics row ───────────────────────────────────────────────
    total_rows_loaded = sum(
        lr.get("rows_loaded", 0) for lr in load_results.values()
    )
    total_rows_dropped = sum(
        r.get("rows_dropped", 0) for r in results.values()
    )
    success_count = sum(
        1 for r in results.values() if r["status"] == STATUS_SUCCESS
    )
    warning_count = sum(
        1 for r in results.values() if r["status"] == STATUS_WARNING
    )
    failed_count = sum(
        1 for r in results.values() if r["status"] == STATUS_FAILED
    )

    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("⏱️ Waktu Eksekusi", f"{elapsed_ms:.0f} ms")
    m2.metric("✅ Baris Dimuat", f"{total_rows_loaded:,}")
    m3.metric("🗑️ Baris Dihapus", f"{total_rows_dropped:,}")
    m4.metric("🟢 Sukses", f"{success_count} file")
    m5.metric(
        "⚠️ Warning / ❌ Gagal",
        f"{warning_count} / {failed_count}",
    )

    st.markdown("<br>", unsafe_allow_html=True)

    # ── Per-file result cards ────────────────────────────────────────────
    for table_name, t_result in results.items():
        load_res = load_results.get(table_name, {})
        status = t_result["status"]

        if status == STATUS_SUCCESS:
            header_icon = "✅"
            status_color = "#48bb78"
            expanded = False
        elif status == STATUS_WARNING:
            header_icon = "⚠️"
            status_color = "#f6ad55"
            expanded = True
        else:
            header_icon = "❌"
            status_color = "#fc8181"
            expanded = True

        rows_in = t_result.get("rows_in", 0)
        rows_out = t_result.get("rows_out", 0)
        rows_dropped = t_result.get("rows_dropped", 0)
        rows_loaded = load_res.get("rows_loaded", 0)

        with st.expander(
            f"{header_icon} **{table_name}.csv** — {status} "
            f"| {rows_in} in → {rows_out} clean → {rows_loaded} loaded",
            expanded=expanded,
        ):
            col_a, col_b, col_c, col_d = st.columns(4)
            col_a.metric("Baris Masuk", rows_in)
            col_b.metric("Baris Bersih", rows_out)
            col_c.metric("Baris Dihapus", rows_dropped)
            col_d.metric("Baris Di-load", rows_loaded)

            st.markdown("<br>", unsafe_allow_html=True)

            # Log events viewer
            events = t_result.get("events", [])
            if events:
                st.markdown("**📋 Pipeline Event Log:**")
                log_lines_html: List[str] = []
                for ev in events:
                    if "STAGE" in ev or "PIPELINE" in ev:
                        cls = "log-line-stage"
                    elif "Gagal" in ev or "FAILED" in ev or "gagal" in ev:
                        cls = "log-line-error"
                    elif "Menghapus" in ev or "Warning" in ev or "kosong" in ev:
                        cls = "log-line-warning"
                    elif "Standardisasi" in ev or "valid" in ev or "Berhasil" in ev:
                        cls = "log-line-success"
                    else:
                        cls = "log-line-info"
                    safe_ev = (
                        ev.replace("&", "&amp;")
                        .replace("<", "&lt;")
                        .replace(">", "&gt;")
                    )
                    log_lines_html.append(
                        f'<div class="{cls}">&gt; {safe_ev}</div>'
                    )

                st.markdown(
                    '<div class="log-container">'
                    + "\n".join(log_lines_html)
                    + "</div>",
                    unsafe_allow_html=True,
                )

            # Preview transformed dataframe
            df = t_result.get("dataframe")
            if df is not None and len(df) > 0:
                st.markdown("<br>", unsafe_allow_html=True)
                st.markdown(
                    f"**🔍 Preview Data Bersih** *(5 baris pertama dari {len(df)})*:"
                )
                st.dataframe(
                    df.head(5),
                    use_container_width=True,
                    hide_index=True,
                )

            # Load result message
            if load_res:
                load_msg = load_res.get("message", "")
                if load_res.get("ok"):
                    st.success(f"🗄️ {load_msg}")
                else:
                    st.error(f"❌ Load Error: {load_msg}")


# ---------------------------------------------------------------------------
# UI: Tab 2 – Database Monitor
# ---------------------------------------------------------------------------

def _render_database_monitor() -> None:
    """Full database monitoring workspace."""
    # ── DB Summary header ─────────────────────────────────────────────────
    st.markdown(
        '<div class="section-label">🗄️ Database Overview</div>',
        unsafe_allow_html=True,
    )

    db_exists = Path(DB_FILE).exists()
    if not db_exists:
        st.warning(
            "⚠️ Database belum ada. Jalankan pipeline ETL terlebih dahulu "
            "untuk membuat file sc_data.duckdb."
        )
        return

    summary = get_database_summary(DB_FILE)
    if summary["ok"]:
        s1, s2, s3 = st.columns(3)
        s1.metric("🗂️ Total Tabel", summary["total_tables"])
        s2.metric("📊 Total Baris (semua tabel)", f"{summary['total_rows']:,}")
        last_run_str = summary["last_run"] or "Belum ada"
        s3.metric("🕐 Pipeline Terakhir Dijalankan", last_run_str[:19] if last_run_str != "Belum ada" else last_run_str)
    else:
        st.error(f"❌ {summary['message']}")

    st.markdown("<br>", unsafe_allow_html=True)

    # ── Pipeline Log viewer ───────────────────────────────────────────────
    st.markdown(
        '<div class="section-label">📜 Pipeline Audit Log</div>',
        unsafe_allow_html=True,
    )

    col_log_n, col_log_refresh = st.columns([3, 1])
    with col_log_n:
        log_limit = st.slider(
            "Jumlah log entries yang ditampilkan",
            min_value=10,
            max_value=500,
            value=50,
            step=10,
            key="log_limit_slider",
        )
    with col_log_refresh:
        st.markdown("<br>", unsafe_allow_html=True)
        if st.button("🔄 Refresh", key="btn_refresh_log", use_container_width=True):
            st.rerun()

    log_result = fetch_pipeline_log(limit=log_limit, db_path=DB_FILE)

    if log_result["ok"] and log_result["dataframe"] is not None:
        log_df = log_result["dataframe"]
        if log_df.empty:
            st.info("ℹ️ Belum ada log pipeline. Jalankan pipeline terlebih dahulu.")
        else:
            # Style the status column
            def _style_status(val: str) -> str:
                if val == STATUS_SUCCESS:
                    return "color: #48bb78; font-weight: 700"
                elif val == STATUS_WARNING:
                    return "color: #f6ad55; font-weight: 700"
                elif val == STATUS_FAILED:
                    return "color: #fc8181; font-weight: 700"
                return ""

            display_df = log_df.drop(columns=["logs_payload"], errors="ignore")
            st.dataframe(
                display_df.style.map(_style_status, subset=["status"]),
                use_container_width=True,
                hide_index=True,
                height=300,
            )

            st.markdown(f"*Menampilkan {len(log_df)} log entries terbaru.*")

            # Expandable payload viewer
            if not log_df.empty and "logs_payload" in log_df.columns:
                st.markdown("<br>", unsafe_allow_html=True)
                st.markdown(
                    '<div class="section-label">🔎 Detail Log Payload</div>',
                    unsafe_allow_html=True,
                )
                selected_idx = st.selectbox(
                    "Pilih Log ID untuk melihat detail payload:",
                    options=log_df["id"].tolist(),
                    key="log_detail_select",
                )
                if selected_idx is not None:
                    row = log_df[log_df["id"] == selected_idx]
                    if not row.empty:
                        payload_str = row["logs_payload"].iloc[0]
                        st.markdown(
                            f"**File:** `{row['file_name'].iloc[0]}` | "
                            f"**Status:** `{row['status'].iloc[0]}` | "
                            f"**Timestamp:** `{str(row['timestamp'].iloc[0])[:19]}`"
                        )
                        try:
                            import json
                            payload_list = json.loads(payload_str)
                            log_lines_html: List[str] = []
                            for ev in payload_list:
                                if "STAGE" in ev or "PIPELINE" in ev:
                                    cls = "log-line-stage"
                                elif "Gagal" in ev or "gagal" in ev:
                                    cls = "log-line-error"
                                elif "Menghapus" in ev or "kosong" in ev:
                                    cls = "log-line-warning"
                                elif "valid" in ev or "Berhasil" in ev:
                                    cls = "log-line-success"
                                else:
                                    cls = "log-line-info"
                                safe_ev = (
                                    ev.replace("&", "&amp;")
                                    .replace("<", "&lt;")
                                    .replace(">", "&gt;")
                                )
                                log_lines_html.append(
                                    f'<div class="{cls}">&gt; {safe_ev}</div>'
                                )
                            st.markdown(
                                '<div class="log-container">'
                                + "\n".join(log_lines_html)
                                + "</div>",
                                unsafe_allow_html=True,
                            )
                        except Exception:
                            st.code(payload_str, language="json")
    else:
        st.error(f"❌ {log_result.get('message', 'Gagal membaca log.')}")

    # ── Academic table browser ────────────────────────────────────────────
    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown(
        '<div class="section-label">🔬 Academic Table Browser</div>',
        unsafe_allow_html=True,
    )

    tables_result = list_database_tables(DB_FILE)
    available_tables: List[str] = [
        t["name"] for t in tables_result.get("tables", [])
        if t["name"] != "pipeline_log"
    ]

    if not available_tables:
        st.info("ℹ️ Belum ada tabel akademik. Jalankan pipeline untuk memuat data.")
        return

    # Show table summary pills
    all_tables_data = tables_result.get("tables", [])
    academic_tables_data = [t for t in all_tables_data if t["name"] != "pipeline_log"]

    if academic_tables_data:
        cols = st.columns(min(len(academic_tables_data), 6))
        for ci, t_info in enumerate(academic_tables_data):
            with cols[ci % 6]:
                st.markdown(
                    f"""
                    <div class="glass-card" style="text-align:center;padding:0.8rem;">
                        <div style="font-size:1.3rem;">📊</div>
                        <div style="font-weight:700;color:#63b3ed;font-size:0.8rem;
                             margin-top:0.2rem;">{t_info['name']}</div>
                        <div style="font-size:0.7rem;color:#64748b;">
                            {t_info['row_count']:,} baris</div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

    st.markdown("<br>", unsafe_allow_html=True)

    # Table selector
    col_sel, col_lim = st.columns([3, 1])
    with col_sel:
        selected_table = st.selectbox(
            "Pilih tabel untuk dilihat isinya:",
            options=available_tables,
            key="table_browser_select",
        )
    with col_lim:
        row_limit = st.number_input(
            "Maks. baris",
            min_value=10,
            max_value=5000,
            value=100,
            step=50,
            key="table_row_limit",
        )

    if selected_table:
        fetch_result = fetch_table(selected_table, limit=int(row_limit), db_path=DB_FILE)
        if fetch_result["ok"] and fetch_result["dataframe"] is not None:
            df = fetch_result["dataframe"]
            total = fetch_result["total_rows"]

            st.markdown(
                f"**Tabel:** `{selected_table}` | "
                f"**Menampilkan:** {len(df)} dari {total:,} baris"
            )
            st.dataframe(
                df,
                use_container_width=True,
                hide_index=True,
                height=420,
            )

            # Download button for the displayed data
            csv_export = df.to_csv(index=False).encode("utf-8")
            st.download_button(
                label=f"⬇️ Download {selected_table} ({len(df)} baris) sebagai CSV",
                data=csv_export,
                file_name=f"{selected_table}_export.csv",
                mime="text/csv",
                key=f"dl_{selected_table}",
            )
        else:
            st.error(f"❌ {fetch_result.get('message', 'Gagal membaca tabel.')}")

    # ── DuckDB SQL playground ─────────────────────────────────────────────
    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown(
        '<div class="section-label">💻 SQL Playground</div>',
        unsafe_allow_html=True,
    )

    default_query = (
        "-- Contoh: join mahasiswa dan krs\n"
        "SELECT m.nim, m.nama, COUNT(k.id_krs) as jumlah_krs\n"
        "FROM mahasiswa m\n"
        "LEFT JOIN krs k ON m.nim = k.nim\n"
        "GROUP BY m.nim, m.nama\n"
        "ORDER BY jumlah_krs DESC\n"
        "LIMIT 20;"
    )

    sql_query = st.text_area(
        "Tulis query SQL DuckDB:",
        value=default_query,
        height=180,
        key="sql_playground_input",
    )

    col_exec, col_clear_sql = st.columns([2, 1])
    with col_exec:
        run_sql = st.button(
            "▶️ Eksekusi Query",
            key="btn_run_sql",
            use_container_width=True,
            type="primary",
        )
    with col_clear_sql:
        if st.button("🗑️ Reset Query", key="btn_reset_sql", use_container_width=True):
            st.session_state["sql_playground_input"] = default_query
            st.rerun()

    if run_sql and sql_query.strip():
        _run_sql_playground(sql_query.strip())


def _run_sql_playground(query: str) -> None:
    """Execute a user-provided SQL query against DuckDB and display results."""
    import duckdb

    try:
        with duckdb.connect(DB_FILE) as conn:
            start = time.perf_counter()
            result_df = conn.execute(query).df()
            elapsed = (time.perf_counter() - start) * 1000

        st.success(
            f"✅ Query berhasil dieksekusi dalam **{elapsed:.1f} ms** "
            f"— {len(result_df)} baris dikembalikan."
        )
        st.dataframe(result_df, use_container_width=True, hide_index=True, height=350)

        csv_export = result_df.to_csv(index=False).encode("utf-8")
        st.download_button(
            label=f"⬇️ Download hasil query ({len(result_df)} baris)",
            data=csv_export,
            file_name="query_result.csv",
            mime="text/csv",
            key="dl_sql_result",
        )

    except duckdb.CatalogException as ce:
        st.error(f"❌ Tabel tidak ditemukan: {ce}")
    except duckdb.ParserException as pe:
        st.error(f"❌ Syntax error pada query: {pe}")
    except duckdb.BinderException as be:
        st.error(f"❌ Kolom atau referensi tidak valid: {be}")
    except Exception as exc:
        st.error(f"❌ Query error: {exc}")


# ---------------------------------------------------------------------------
# Main application entry point
# ---------------------------------------------------------------------------

def main() -> None:
    """
    Top-level application orchestrator.
    Execution order:
        1. Inject styles
        2. Init session state
        3. Render sidebar
        4. Render hero
        5. Render tab workspace
    """
    _inject_styles()
    _init_session_state()
    _render_sidebar()
    _render_hero()

    # ── Main workspace tabs ───────────────────────────────────────────────
    tab_pipeline, tab_monitor = st.tabs(
        ["🚀  Pipeline Ingestion", "🔍  Database Monitor"]
    )

    with tab_pipeline:
        st.markdown("<br>", unsafe_allow_html=True)
        _render_upload_section()
        st.markdown("<hr>", unsafe_allow_html=True)
        _render_pipeline_controls()
        _render_pipeline_results()

    with tab_monitor:
        st.markdown("<br>", unsafe_allow_html=True)
        _render_database_monitor()

    # ── Footer ────────────────────────────────────────────────────────────
    st.markdown(
        """
        <hr>
        <div style="text-align:center;color:#334155;font-size:0.75rem;
             padding-bottom:2rem;font-family:'JetBrains Mono',monospace;">
            SC-DATA · Smart Campus Data & AI Assistant · ETL Pipeline v""" + APP_VERSION + """ · 
            Built with Streamlit · Pandas · DuckDB
        </div>
        """,
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    main()
