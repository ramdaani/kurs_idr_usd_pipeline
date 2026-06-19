# Automated USD to IDR Data Pipeline Using Apache Airflow & PostgreSQL

Proyek ini adalah sebuah data pipeline ETL (Extract, Transform, Load) otomatis yang dirancang untuk memantau dan menyimpan data kurs pertukaran mata uang USD ke IDR secara berkala. Proyek ini dibangun menggunakan **Apache Airflow** yang dideploy via **Astro CLI** di dalam lingkungan Docker, dengan **PostgreSQL** sebagai tempat penyimpanan data (*Data Warehouse*) lokal.

---

## 🚀 Arsitektur & Alur Kerja (ETL)

1. **Extract**: Pipeline mengambil data kurs mata uang asing secara real-time dari API publik (`https://open.er-api.com/v6/latest/USD`) menggunakan library `requests`.
2. **Transform**: Data mentah berupa nilai kurs (rate) dikonversi ke tipe data *float*, waktu pembaruan API dibersihkan menggunakan `pandas`, dan ditambahkan *timestamp* penarikan lokal (`fetched_at`).
3. **Load**: Data hasil transformasi disimpan secara aman ke dalam tabel bernama `daily_usd_idr_rates` di database PostgreSQL (`financial_db`) menggunakan `PostgresHook` bawaan Airflow.

---

## 🛠️ Tech Stack yang Digunakan

* **Orchestrator**: Apache Airflow (Astro Runtime v3.2-5 / Python 3.13)
* **Database**: PostgreSQL 15+
* **Database Client**: pgAdmin 4
* **Containerization**: Docker Desktop
* **Libraries**: `requests`, `pandas`, `psycopg2-binary`, `apache-airflow-providers-postgres`

---

## 📋 Langkah-Langkah Instalasi & Setup (Step-by-Step)

### Langkah 1: Persiapan Lingkungan & Dependency
1. Pastikan **Docker Desktop** sudah menyala di laptop.
2. Tambahkan *provider* Postgres dan library yang dibutuhkan pada file `requirements.txt` di dalam folder proyek Anda:
```text
   apache-airflow-providers-postgres
   requests
   pandas
   psycopg2-binary
```
### Langkah 2: Menyalakan Airflow & Postgres via Astro CLI
- Buka terminal di VS Code pada direktori proyek Anda.
- Jalankan perintah berikut untuk membangunkan seluruh kontainer Docker:

```Bash
astro dev start
```

Tunggu sampai terminal menampilkan informasi port lokal. Airflow Webserver akan berjalan di port 11685 (atau port dinamis lain yang diberikan Astro).

### Langkah 3: Membuat Database Khusus di PostgreSQL
Secara bawaan, Astro menggunakan superuser postgres. Kita perlu membuat database mandiri bernama financial_db:
- Masuk ke dalam prompt PostgreSQL di dalam kontainer Docker lewat terminal Anda (Ganti [CONTAINER_ID] dengan ID kontainer Postgres Anda yang aktif):

```Bash
docker exec -it [CONTAINER_ID] psql -U postgres -d postgres
```

Jalankan perintah SQL berikut untuk membuat database baru:
```Sql
CREATE DATABASE financial_db;
```
Keluar dari prompt Postgres dengan mengetik \q.

### Langkah 4: Mendaftarkan Koneksi di Dashboard Airflow
1. Buka browser dan akses dashboard Airflow di http://localhost:11685.
2. Pilih menu Admin > Connections pada top bar, lalu klik ikon + (Add a new record).
3. Isi detail koneksi sebagai berikut untuk menjembatani Airflow ke database baru kita:
- Connection Id: postgres_default
- Connection Type: Postgres
- Host: postgres
- Schema: financial_db
- Login: postgres
- Password: postgres
- Port: 5432
4. Gulir ke bawah lalu klik Save.

### Langkah 5: Deploy DAG & Menjalankan Pipeline
- Letakkan kode script Python pipeline Anda di dalam folder dags/kurs_pipeline_v2.py.
- Kembali ke dashboard Airflow, aktifkan sakelar (toggle) DAG idr_kurs_monitor_fresh menjadi On (Berwarna Biru).
- Untuk menguji coba langsung tanpa menunggu jadwal, klik tombol Trigger DAG (ikon Play) di pojok kanan atas halaman DAG tersebut.
- Jika tugas jalan_kan_etl_kurs berubah menjadi warna Hijau Tua (Success), artinya pipeline berhasil menembus database!

### Langkah 6: Monitoring Data Menggunakan pgAdmin
Untuk memantau data yang masuk secara visual melalui pgAdmin di laptop lokal Anda:
1. Buka pgAdmin, klik kanan pada Servers > Register > Server....
2. Pada tab General, beri nama (misal: Astro Airflow Postgres).
3. Pada tab Connection, gunakan port hasil mapping eksternal dari Astro CLI (bukan port internal 5432):
- Host name/address: localhost
- Port: 13260 (Sesuaikan dengan port forwarding Postgres pada Docker Desktop Anda)
- Maintenance database: financial_db
- Username: postgres
- Password: postgres
4. Klik Save. Anda sekarang dapat melihat tabel daily_usd_idr_rates di dalam Schemas -> public -> Tables.

## ⏱️ Jadwal Otomatisasi (Schedules)
Pipeline ini dikonfigurasi menggunakan parameter schedule='@daily'. Ini berarti Airflow akan otomatis berjalan di latar belakang setiap hari pada pukul 00:00 UTC atau tepat pukul 07:00 pagi WIB selama mesin Docker Desktop Anda dalam keadaan menyala.
