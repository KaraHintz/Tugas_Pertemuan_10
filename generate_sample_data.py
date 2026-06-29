"""
generate_sample_data.py
=======================
Generates 6 realistic sample CSV files for testing the SC-DATA ETL pipeline.

Intentionally injects:
  - Null/empty values in optional and PK columns
  - Duplicate rows
  - Mixed-case IDs and names
  - Whitespace padding in ID fields

Run from the project root:
    python generate_sample_data.py
"""

import os
import random
import string
from pathlib import Path

import pandas as pd

OUTPUT_DIR = Path("sample_data")
OUTPUT_DIR.mkdir(exist_ok=True)

random.seed(42)


def rand_str(prefix: str, n: int = 3) -> str:
    return prefix + "".join(random.choices(string.digits, k=n))


PRODI_IDS = ["IF", "SI", "TK", "MI", "BD"]
SEMESTERS = ["2023/2024 Ganjil", "2023/2024 Genap", "2024/2025 Ganjil"]
STATUS_HADIR = ["HADIR", "IZIN", "ALFA", "SAKIT"]
KOMPONEN = ["UTS", "UAS", "TUGAS", "PRAKTIKUM", "KUIS"]

FIRST_NAMES = [
    "Budi", "Siti", "Ahmad", "dewi", "rina", "HENDRA", "fajar",
    "Nurul", "rizky", "MAYA", "DIAN", "andre", "Lina", "bagas",
    "Fitri", "WAHYU", "Eko", "sari", "agus", "CITRA",
]
LAST_NAMES = [
    "Santoso", "Rahayu", "Hidayat", "Permata", "wibowo", "KURNIAWAN",
    "Pratama", "SUSANTO", "LESTARI", "Purnama",
]


def random_name() -> str:
    return f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"


def random_email(name: str) -> str:
    clean = name.lower().replace(" ", ".").replace("'", "")
    return f"{clean}@kampus.ac.id"


# ---------------------------------------------------------------------------
# mahasiswa
# ---------------------------------------------------------------------------
nims = [f" {rand_str('NIM', 6)} " for _ in range(40)]
nims = list(dict.fromkeys(nims))[:35]

mahasiswa_rows = []
for nim in nims:
    name = random_name()
    email = random_email(name) if random.random() > 0.05 else None
    prodi = random.choice(PRODI_IDS) if random.random() > 0.03 else None
    mahasiswa_rows.append({"nim": nim, "nama": name, "email": email, "id_prodi": prodi})

mahasiswa_rows += mahasiswa_rows[:3]
mahasiswa_rows.append({"nim": None, "nama": "Ghost User", "email": "ghost@test.com", "id_prodi": "IF"})

df_mahasiswa = pd.DataFrame(mahasiswa_rows)
df_mahasiswa.to_csv(OUTPUT_DIR / "mahasiswa.csv", index=False)
print(f"[OK] mahasiswa.csv   - {len(df_mahasiswa)} rows (incl. 3 duplicates, 1 null PK)")

# ---------------------------------------------------------------------------
# dosen
# ---------------------------------------------------------------------------
nidns = [rand_str("NIDN", 10) for _ in range(15)]
dosen_rows = []
for nidn in nidns:
    name = random_name()
    email = random_email(name) if random.random() > 0.07 else None
    dosen_rows.append({"nidn": nidn, "nama": name, "email": email})

dosen_rows += dosen_rows[:2]

df_dosen = pd.DataFrame(dosen_rows)
df_dosen.to_csv(OUTPUT_DIR / "dosen.csv", index=False)
print(f"[OK] dosen.csv       - {len(df_dosen)} rows (incl. 2 duplicates)")

# ---------------------------------------------------------------------------
# mata_kuliah
# ---------------------------------------------------------------------------
mk_names = [
    "Basis Data", "Pemrograman Web", "Kecerdasan Buatan", "Jaringan Komputer",
    "Sistem Operasi", "Struktur Data", "Algoritma dan Pemrograman",
    "Rekayasa Perangkat Lunak", "Data Mining", "Machine Learning",
]
kode_mks = [f"MK{i:03d}" for i in range(1, len(mk_names) + 1)]
sks_options = [2, 3, 4]

mk_rows = []
for kode, nama in zip(kode_mks, mk_names):
    sks = random.choice(sks_options) if random.random() > 0.05 else None
    mk_rows.append({"kode_mk": kode, "nama_mk": nama, "sks": sks})

df_mk = pd.DataFrame(mk_rows)
df_mk.to_csv(OUTPUT_DIR / "mata_kuliah.csv", index=False)
print(f"[OK] mata_kuliah.csv - {len(df_mk)} rows")

# ---------------------------------------------------------------------------
# krs
# ---------------------------------------------------------------------------
clean_nims = [n.strip() for n in nims]
krs_rows = []
krs_id = 1
for nim in clean_nims[:30]:
    n_mk = random.randint(3, 6)
    mks = random.sample(kode_mks, min(n_mk, len(kode_mks)))
    for kode in mks:
        semester = random.choice(SEMESTERS)
        krs_rows.append({
            "id_krs": f"KRS{krs_id:05d}",
            "nim": nim,
            "kode_mk": kode,
            "semester": semester,
        })
        krs_id += 1

krs_rows += krs_rows[:5]
krs_rows.append({
    "id_krs": None,
    "nim": clean_nims[0],
    "kode_mk": kode_mks[0],
    "semester": "2024/2025 Ganjil",
})

df_krs = pd.DataFrame(krs_rows)
df_krs.to_csv(OUTPUT_DIR / "krs.csv", index=False)
print(f"[OK] krs.csv         - {len(df_krs)} rows (incl. 5 duplicates, 1 null PK)")

# ---------------------------------------------------------------------------
# nilai
# ---------------------------------------------------------------------------
krs_ids = [r["id_krs"] for r in krs_rows if r["id_krs"] is not None][:80]
nilai_rows = []
nilai_id = 1
for id_krs in krs_ids:
    for komp in random.sample(KOMPONEN, random.randint(2, 4)):
        nilai_angka = round(random.uniform(55, 100), 1) if random.random() > 0.04 else None
        nilai_rows.append({
            "id_nilai": f"NL{nilai_id:06d}",
            "id_krs": id_krs,
            "komponen_nilai": komp,
            "nilai_angka": nilai_angka,
        })
        nilai_id += 1

df_nilai = pd.DataFrame(nilai_rows)
df_nilai.to_csv(OUTPUT_DIR / "nilai.csv", index=False)
print(f"[OK] nilai.csv       - {len(df_nilai)} rows")

# ---------------------------------------------------------------------------
# kehadiran
# ---------------------------------------------------------------------------
absensi_rows = []
absensi_id = 1
for id_krs in krs_ids[:60]:
    for pertemuan in range(1, random.randint(8, 16) + 1):
        status = random.choice(STATUS_HADIR) if random.random() > 0.03 else None
        absensi_rows.append({
            "id_absensi": f"ABS{absensi_id:06d}",
            "id_krs": id_krs,
            "pertemuan_ke": pertemuan,
            "status_hadir": status,
        })
        absensi_id += 1

df_kehadiran = pd.DataFrame(absensi_rows)
df_kehadiran.to_csv(OUTPUT_DIR / "kehadiran.csv", index=False)
print(f"[OK] kehadiran.csv   - {len(df_kehadiran)} rows")

print(f"\n[DONE] Semua 6 file CSV berhasil dibuat di '{OUTPUT_DIR}/'")
print("Langkah berikutnya: streamlit run app.py")
