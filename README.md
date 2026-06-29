# 🏛️ SC-DATA · Smart Campus ETL Pipeline

**Production-Grade ETL Data Pipeline Builder**  
*Proyek Capstone: SC-DATA – Smart Campus Data & AI Assistant*

---

## 📐 Struktur Proyek

```
wise-hubble/
│
├── app.py                          # ← Entry point Streamlit (UI Layer ONLY)
│
├── sc_data_pipeline/               # ← Application package
│   ├── __init__.py
│   │
│   ├── core/                       # ← Business logic (tanpa Streamlit/DuckDB)
│   │   ├── __init__.py
│   │   ├── config.py               # Schema registry, konstanta, DDL
│   │   └── transformer.py          # Pandas ETL engine (Extract→Validate→Clean)
│   │
│   └── data/                       # ← Database layer (tanpa Streamlit/Pandas logic)
│       ├── __init__.py
│       └── database.py             # DuckDB connection, load, logging, monitor
│
├── .streamlit/
│   └── config.toml                 # Streamlit theme & server config
│
├── generate_sample_data.py         # Util: generate 6 CSV sample dengan dirty data
├── requirements.txt
├── .gitignore
└── README.md
```

---

## ⚡ Quick Start

### 1. Instalasi Dependensi

```bash
pip install -r requirements.txt
```

### 2. (Opsional) Generate Sample Data

```bash
python generate_sample_data.py
# → Membuat folder sample_data/ dengan 6 file CSV kotor (null, duplikat, dll.)
```

### 3. Jalankan Aplikasi

```bash
streamlit run app.py
```

Buka browser: **http://localhost:8501**

---

## 🏗️ Arsitektur & Clean Code

Proyek ini menerapkan **Decoupled Architecture** yang ketat:

| Layer | File | Tanggung Jawab |
|-------|------|----------------|
| **UI** | `app.py` | Streamlit rendering, session state, progress UI |
| **Transform** | `core/transformer.py` | Pandas ETL pipeline (murni, no side-effects) |
| **Config** | `core/config.py` | Schema registry, konstanta (zero-dependency) |
| **Database** | `data/database.py` | DuckDB connection, load, audit log, monitor |

---

## 🔄 Pipeline ETL – 5 Tahap

```
Upload CSV
    │
    ▼
[Stage 1] EXTRACT
    CSV bytes → pd.DataFrame (UTF-8/latin-1 fallback)
    │
    ▼
[Stage 2] SCHEMA ENFORCEMENT
    Verifikasi kolom wajib → FAIL jika primary key column hilang
    │
    ▼
[Stage 3] STRUCTURAL INTEGRITY
    • Drop baris: PK kosong
    • Fill 0: kolom numerik kosong
    • Fill 'UNKNOWN': kolom teks kosong
    │
    ▼
[Stage 4] DEDUPLICATION
    Drop baris identik → catat jumlah
    │
    ▼
[Stage 5] STANDARDISATION
    • ID → strip + uppercase + alphanum-only
    • Nama → Title Case
    │
    ▼
[LOAD] DuckDB – CREATE OR REPLACE TABLE (idempotent, atomic)
    │
    ▼
[LOG] pipeline_log → timestamp, status, rows, payload JSON
```

---

## 📊 Schema CSV yang Didukung

| File | Primary Key | Kolom Wajib |
|------|-------------|-------------|
| `mahasiswa.csv` | `nim` | nim, nama, email, id_prodi |
| `dosen.csv` | `nidn` | nidn, nama, email |
| `mata_kuliah.csv` | `kode_mk` | kode_mk, nama_mk, sks |
| `krs.csv` | `id_krs` | id_krs, nim, kode_mk, semester |
| `nilai.csv` | `id_nilai` | id_nilai, id_krs, komponen_nilai, nilai_angka |
| `kehadiran.csv` | `id_absensi` | id_absensi, id_krs, pertemuan_ke, status_hadir |

---

## 🔍 Fitur Database Monitor

- **Pipeline Audit Log** — lihat riwayat semua run dengan status dan payload detail
- **Academic Table Browser** — browse isi setiap tabel akademik dengan paginasi
- **SQL Playground** — jalankan query DuckDB langsung dari browser
- **Export CSV** — download hasil query atau isi tabel sebagai CSV

---

## 🛠️ Teknologi

- **Python 3.10+**
- **Streamlit ≥ 1.35** — UI layer
- **Pandas ≥ 2.2** — Transform engine
- **DuckDB ≥ 1.1** — Embedded analytics database
