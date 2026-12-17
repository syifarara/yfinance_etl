# Stock Market ETL Pipeline – AAPL

## Deskripsi Proyek

Proyek ini merupakan implementasi **ETL (Extract, Transform, Load) Pipeline** untuk mengambil, mengolah, dan menyimpan data historis saham Apple Inc. (AAPL).

Pipeline ini dibangun menggunakan Python, Pandas, Apache Airflow, dan PostgreSQL. Proses ETL dikelola menggunakan Apache Airflow, sedangkan Docker Compose digunakan untuk menjalankan lingkungan aplikasi.

Data historis saham diperoleh dari Yahoo Finance menggunakan library `yfinance`, kemudian diolah sebelum disimpan ke database PostgreSQL.

## Tujuan Proyek

- Mengambil data historis saham AAPL dari Yahoo Finance.
- Melakukan pembersihan dan transformasi data menggunakan Pandas.
- Menghitung Daily Return dan Volatility 20 hari.
- Menyimpan hasil pengolahan data ke PostgreSQL.
- Mengelola tahapan ETL menggunakan Apache Airflow.

## Teknologi yang Digunakan

| Teknologi | Kegunaan |
|---|---|
| Python | Bahasa pemrograman utama |
| Pandas | Pembersihan dan transformasi data |
| yfinance | Mengambil data saham |
| Apache Airflow | Orkestrasi workflow ETL |
| PostgreSQL | Penyimpanan data |
| Docker Compose | Menjalankan lingkungan aplikasi |

## Alur ETL

### 1. Extract

Mengambil data historis saham AAPL dari Yahoo Finance menggunakan library `yfinance`.

Data yang diambil meliputi:
- Open
- High
- Low
- Close
- Volume

Periode pengambilan data: 1 Januari 2023 – 1 Januari 2025.

### 2. Transform

Data diolah menggunakan Pandas melalui beberapa proses:
- Memeriksa dan merapikan struktur data.
- Menangani nilai kosong dengan menghapus baris yang tidak memiliki data lengkap.
- Menghitung Daily Return menggunakan `pct_change()`.
- Menghitung Volatility 20 hari menggunakan `rolling(window=20).std()`.

### 3. Load

Data hasil transformasi dimasukkan ke PostgreSQL dengan mekanisme UPSERT.

Jika data dengan kombinasi `symbol` dan `date` sudah tersedia, data akan diperbarui sehingga tidak menghasilkan duplikasi berdasarkan kedua kolom tersebut.

Lokasi penyimpanan:
- Database: `streaming_db`
- Schema: `yahoo_finance`
- Table: `stock_price`

### 4. Orchestration

Apache Airflow digunakan untuk mengatur urutan proses ETL melalui dua task utama:

1. `create_table`: Membuat schema dan tabel PostgreSQL.
2. `extract_transform_load`: Mengambil, mengolah, dan menyimpan data saham.

## Hasil Proyek

Berdasarkan hasil pengujian dan pengecekan database PostgreSQL:

- **Stock Symbol:** AAPL
- **Total Records:** 482 baris
- **Tanggal Awal Data:** 1 Februari 2023
- **Tanggal Akhir Data:** 31 Desember 2024
- **Database:** PostgreSQL

Data berhasil disimpan dan dapat diperiksa menggunakan query SQL.


## Pembelajaran

Melalui proyek ini, saya mempelajari:
- Implementasi proses ETL menggunakan Python.
- Pengolahan data historis menggunakan Pandas.
- Pengambilan data dari sumber eksternal menggunakan API/library.
- Penyimpanan data ke PostgreSQL.
- Pengelolaan workflow menggunakan Apache Airflow.
- Penggunaan Docker Compose untuk menjalankan lingkungan data pipeline.

## Author

**Data Engineering Portfolio Project**

Dibuat sebagai bagian dari pembelajaran dan pengembangan keterampilan di bidang Data Engineering.