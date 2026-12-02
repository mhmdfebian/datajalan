# DataJalan

Situs belajar data engineering berbahasa Indonesia: jalur belajar, panduan Microsoft Fabric, kamus istilah, visual konsep Spark dan Delta, Lab SQL dengan penilaian otomatis, latihan DP-600/DP-700 dan interview, lowongan, serta kabar terbaru.

## Isi repo

| File | Fungsi |
|---|---|
| `index.html` | Seluruh halaman: HTML, CSS, dan JavaScript dalam satu file |
| `exercises.json` | Soal Lab SQL beserta data contoh dan hasil yang diharapkan |
| `exercises.py` | Sumber soal; menjalankan solusi di SQLite lalu menulis `exercises.json` |

## Menjalankan secara lokal

Halaman memuat `exercises.json` dengan `fetch`, jadi buka lewat server lokal, bukan langsung dari file:

```bash
python3 -m http.server 8000
# buka http://localhost:8000
```

Lab SQL mengunduh Pyodide (SQLite di browser) dari cdn.jsdelivr.net saat query pertama dijalankan.

## Menambah atau mengubah soal

Edit daftar `EX` di `exercises.py`, lalu jalankan:

```bash
python3 exercises.py
```

Skrip menjalankan setiap `solusi` terhadap `setup` di SQLite dan menyimpan hasilnya sebagai jawaban yang diharapkan.

## Fitur yang bergantung pada Claude

Saat dibuka sebagai artifact di Claude, halaman memakai kapabilitas `db` (pendaftaran newsletter dan lowongan dari pengelola) serta `sample` (umpan balik AI). Di luar Claude, fitur itu menampilkan pesan bahwa fiturnya tidak tersedia, dan bagian lain tetap berfungsi.
