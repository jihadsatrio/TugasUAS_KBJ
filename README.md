# Sistem Aggregator Data Titik Panas (Hotspot) & Kebakaran Lahan Indonesia

UAS Komputasi Berbasis Jaringan — Kelompok 3, S2 Informatika UNESA.
Pipeline ETL terdistribusi: **Celery Beat → RabbitMQ (Topic Exchange) → Celery Workers → MySQL**, dipantau dengan **Flower**.

```
 Celery Beat ──tick──▶ [hotspot.scheduler.tick] ──▶ q.scheduler ─┐
                                                                 ▼
                                    worker-extract (baca CSV/JSON + validasi GeoJSON, pecah batch)
                                                   │
               ┌───────── hotspot.transform.vegetation ─────────┐   hotspot.transform.nonveg
               ▼                                                 ▼
     q.transform.vegetation (PRIORITAS, type 0)        q.transform.nonveg (type 1,2,3)
     worker-transform-veg                               worker-transform-nonveg
               │  hotspot.load.vegetation                        │ hotspot.load.nonveg
               └──────────────────────┬──────────────────────────┘
                                      ▼  binding hotspot.load.#
                                   q.load → worker-load → MySQL (hotspot, hotspot_summary, ingestion_log)
```

## Struktur proyek

| Berkas | Isi |
|---|---|
| `docker-compose.yml` | RabbitMQ, MySQL 8, 4 jenis worker, Beat, Flower (Langkah 1) |
| `sql/init.sql` | 3 tabel: `ingestion_log`, `hotspot`, `hotspot_summary` (Langkah 2) |
| `app/celery_app.py` | Topic exchange `hotspot`, queue & routing key, jadwal Beat |
| `app/tasks/scheduler.py` | Lapisan 1 — Beat memajukan jendela waktu (default 7 hari = simulasi mingguan) |
| `app/tasks/extract.py` + `app/readers.py` | Lapisan 2 — baca CSV/JSON FIRMS, validasi 15 kolom, pecah batch & pilih jalur (Langkah 3) |
| `app/tasks/transform.py` + `app/transform_utils.py` + `app/geo.py` | Lapisan 3 — UTC→ISO 8601 WIB, koordinat→provinsi/kabupaten, label confidence/tipe/FRP (Langkah 4) |
| `app/tasks/load.py` + `app/store.py` | Lapisan 4 — UPSERT anti-duplikat + rekap per daerah (Langkah 5) |
| `scripts/inspect_dataset.py` | Angka Tabel 1 dan grafik Gambar 1 |
| `scripts/baseline_sequential.py` | Pembanding "cara biasa" (satu proses) |
| `scripts/trigger_run.py` | Menjalankan seluruh data lewat antrean & mengukur waktunya |
| `scripts/run_benchmarks.sh` / `.ps1` | Uji 1, 2, 3 secara otomatis (Langkah 6), versi Linux/Mac dan Windows |
| `scripts/generate_sample_data.py` | Data sintetis untuk uji coba sebelum data asli siap |
| `tests/test_transform.py` | Unit test transformasi |

## Cara menjalankan

1. **Siapkan data**
   - Unduh arsip negara Indonesia VIIRS S-NPP dari https://firms.modaps.eosdis.nasa.gov/country/ lalu taruh di `data/raw/`
     dengan nama `viirs-snpp_2025_Indonesia.csv` (dan `viirs-snpp_2026_Indonesia.csv` atau `.json` untuk periode lanjutan).
   - GeoJSON kabupaten/kota sudah disertakan di `data/geo/indonesia_kabkota.geojson`
     (bisa diunduh ulang dengan `scripts/download_geojson.sh`).
   - Belum punya data asli? `python scripts/generate_sample_data.py --rows 96056 --year 2025` (hanya untuk uji coba).

2. **Nyalakan semua layanan**
   ```bash
   docker compose up -d --build
   docker compose logs -f worker-extract      # lihat tick Beat & extract
   ```
   - Flower: http://localhost:5555 · RabbitMQ: http://localhost:15672 (hotspot/hotspot123)
   - Beat otomatis memproses 1 jendela 7 hari per berkas setiap 30 detik (atur `WINDOW_DAYS`, `BEAT_INTERVAL_SEC`).

3. **Inspeksi data (Tabel 1)**
   ```bash
   docker compose exec worker-extract python scripts/inspect_dataset.py data/raw/viirs-snpp_2025_Indonesia.csv
   ```

4. **Uji performa (Langkah 6)**
   ```bash
   ./scripts/run_benchmarks.sh          # hasil: results/benchmark_results.csv
   ```
   - Uji 1: `baseline_sequential.py` vs pipeline antrean.
   - Uji 2: `--mode single` (semua ke `q.transform.single`) vs `--mode split` (jalur vegetasi & non-vegetasi terpisah).
     Selain total waktu, dicatat **rata-rata latensi per jendela** sampai data vegetasi tuntas.
   - Uji 3: concurrency worker transform & load = 1, 2, 4.

5. **Contoh query hasil**
   ```sql
   SELECT province, SUM(total_hotspot) total, SUM(frp_high_count) api_tinggi
   FROM hotspot_summary WHERE obs_date BETWEEN '2025-07-01' AND '2025-09-30'
   GROUP BY province ORDER BY total DESC LIMIT 10;
   ```

Unit test: `docker compose exec worker-extract pytest -q`

## Pengguna Windows

1. Pasang **Docker Desktop** (backend WSL 2) dan pastikan statusnya *Engine running*.
2. Ekstrak zip, buka **PowerShell** di folder proyek, lalu:
   ```powershell
   docker compose up -d --build
   docker compose exec worker-extract python scripts/inspect_dataset.py data/raw/viirs-snpp_2025_Indonesia.csv
   powershell -ExecutionPolicy Bypass -File .\scripts\run_benchmarks.ps1
   ```
   `run_benchmarks.ps1` adalah versi Windows dari `run_benchmarks.sh`; isinya sama (Uji 1, 2, 3).
3. Semua worker tetap berjalan di Linux di dalam container, jadi tidak ada perbedaan perilaku Celery.
4. Bila ingin menjalankan worker **langsung di Windows tanpa Docker** (tidak disarankan), Celery tidak mendukung
   pool `prefork` di Windows. Tambahkan `--pool=threads` (atau `--pool=solo`), contoh:
   ```powershell
   copy .env.example .env
   pip install -r requirements.txt
   celery -A app.celery_app worker -n tveg@%h -Q q.transform.vegetation,q.transform.single --pool=threads -c 2
   ```
5. Atur Docker Desktop (Settings → Resources) agar memakai minimal 4 CPU sebelum benchmark, karena jumlah core
   menentukan hasil Uji 1 dan Uji 3.

## Keputusan desain (bisa dikutip di laporan)

- **Idempoten**: `record_hash` = SHA-1(lat, lon, tanggal, jam, satelit, instrumen) dengan indeks UNIQUE + `INSERT … ON DUPLICATE KEY UPDATE`.
  Rekap dihitung ulang dari tabel `hotspot` untuk (provinsi, kabupaten, tanggal) yang terdampak, bukan ditambah +1, jadi aman bila task diulang.
- **Keandalan**: `task_acks_late` + `prefetch_multiplier=1` (pesan tidak hilang bila worker mati, pembagian kerja merata);
  Load worker otomatis retry dengan backoff saat deadlock MySQL.
- **Jendela waktu**: `ingestion_log` mencatat setiap jendela (UNIQUE per run), sehingga Beat tidak memproses jendela yang sama dua kali.
- **Kelas FRP**: Rendah < 5 MW ≤ Sedang < 20 MW ≤ Tinggi (median data 4,69 MW; ubah lewat `FRP_LOW_MAX`/`FRP_MEDIUM_MAX`).
- **Titik di laut/garis pantai**: dicocokkan ke wilayah terdekat (≤ 0,1° ≈ 11 km), ditandai `geo_match='nearest'`.

## Catatan

- GeoJSON bawaan berasal dari GADM (versi lama, 33–34 provinsi; Papua belum dimekarkan).
  Untuk 38 provinsi, ganti berkasnya lalu set `GEO_PROVINCE_FIELD`/`GEO_REGENCY_FIELD` sesuai nama properti.
- Hasil kecepatan sangat bergantung jumlah core CPU. Di mesin 2 core, pipeline antrean hanya sedikit lebih cepat dari baseline
  karena MySQL, RabbitMQ, dan worker berebut CPU yang sama; jalankan benchmark di laptop/server dengan ≥ 4 core untuk hasil yang representatif.
