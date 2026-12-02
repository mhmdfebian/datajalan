import sqlite3, json, sys

EX = [
 dict(id="dedup", judul="Hapus duplikat pelanggan", level="Mudah", topik="Dedup",
  soal="Tabel <code>pelanggan_raw</code> berisi data dari beberapa kali ekstraksi, jadi satu pelanggan bisa muncul berkali-kali. Ambil <b>satu baris per customer_id</b>, yaitu versi dengan <code>updated_at</code> paling baru. Kolom keluaran: customer_id, nama, kota, updated_at.",
  setup="""CREATE TABLE pelanggan_raw(customer_id INT, nama TEXT, kota TEXT, updated_at TEXT);
INSERT INTO pelanggan_raw VALUES
(1,'Andi','Bandung','2026-01-05'),(1,'Andi','Jakarta','2026-03-10'),
(2,'Budi','Surabaya','2026-02-01'),(2,'Budi','Sidoarjo','2026-01-11'),
(3,'Citra','Medan','2026-01-20'),(3,'Citra','Medan','2026-01-20'),(3,'Citra S.','Medan','2026-04-02'),
(4,'Dewi','Makassar','2026-03-15');""",
  awal="SELECT *\nFROM pelanggan_raw;",
  solusi="""WITH urut AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY customer_id ORDER BY updated_at DESC) AS rn
  FROM pelanggan_raw
)
SELECT customer_id, nama, kota, updated_at
FROM urut WHERE rn = 1
ORDER BY customer_id;""",
  pyspark="""from pyspark.sql import Window, functions as F
w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
hasil = (df.withColumn("rn", F.row_number().over(w))
           .filter("rn = 1").drop("rn"))""",
  catatan="ROW_NUMBER lebih aman daripada GROUP BY + MAX karena kolom lain (nama, kota) ikut terambil dari baris yang sama. Kalau ada dua baris dengan updated_at sama, tambahkan kolom pemutus seri di ORDER BY agar hasilnya deterministik."),
 dict(id="running", judul="Total berjalan per toko", level="Mudah", topik="Window function",
  soal="Hitung <b>total penjualan berjalan</b> (kumulatif) untuk setiap toko, diurutkan per tanggal. Kolom keluaran: toko, tanggal, nilai, total_berjalan.",
  setup="""CREATE TABLE penjualan(toko TEXT, tanggal TEXT, nilai INT);
INSERT INTO penjualan VALUES
('Bekasi','2026-11-01',120),('Bekasi','2026-11-02',80),('Bekasi','2026-11-03',150),
('Depok','2026-11-01',200),('Depok','2026-11-02',50),('Depok','2026-11-04',90);""",
  awal="SELECT toko, tanggal, nilai\nFROM penjualan;",
  solusi="""SELECT toko, tanggal, nilai,
  SUM(nilai) OVER (PARTITION BY toko ORDER BY tanggal
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total_berjalan
FROM penjualan
ORDER BY toko, tanggal;""",
  pyspark="""w = (Window.partitionBy("toko").orderBy("tanggal")
       .rowsBetween(Window.unboundedPreceding, Window.currentRow))
hasil = df.withColumn("total_berjalan", F.sum("nilai").over(w))""",
  catatan="Tulis frame ROWS secara eksplisit. Default-nya RANGE, yang memperlakukan tanggal kembar sebagai satu kelompok dan bisa menghasilkan angka berbeda."),
 dict(id="lag", judul="Selisih harga harian", level="Mudah", topik="Window function",
  soal="Untuk setiap komoditas, hitung <b>selisih harga</b> terhadap hari sebelumnya. Hari pertama tiap komoditas bernilai NULL. Kolom keluaran: komoditas, tanggal, harga, selisih.",
  setup="""CREATE TABLE harga(komoditas TEXT, tanggal TEXT, harga INT);
INSERT INTO harga VALUES
('Beras','2026-11-01',13500),('Beras','2026-11-02',13600),('Beras','2026-11-03',13550),
('Cabai','2026-11-01',42000),('Cabai','2026-11-02',47000),('Cabai','2026-11-03',45500);""",
  awal="SELECT * FROM harga;",
  solusi="""SELECT komoditas, tanggal, harga,
  harga - LAG(harga) OVER (PARTITION BY komoditas ORDER BY tanggal) AS selisih
FROM harga
ORDER BY komoditas, tanggal;""",
  pyspark="""w = Window.partitionBy("komoditas").orderBy("tanggal")
hasil = df.withColumn("selisih", F.col("harga") - F.lag("harga").over(w))""",
  catatan="LAG mengambil nilai baris sebelumnya di partisi yang sama. Pasangannya, LEAD, mengambil baris sesudahnya."),
 dict(id="topn", judul="Dua produk teratas per kategori", level="Sedang", topik="Window function",
  soal="Ambil <b>2 produk dengan omzet tertinggi</b> di setiap kategori, beserta peringkatnya (1 atau 2). Kolom keluaran: kategori, produk, omzet, peringkat.",
  setup="""CREATE TABLE omzet_produk(kategori TEXT, produk TEXT, omzet INT);
INSERT INTO omzet_produk VALUES
('Elektronik','Earbuds',540),('Elektronik','Powerbank',820),('Elektronik','Kabel USB-C',310),('Elektronik','Smartwatch',990),
('Fashion','Kaos',450),('Fashion','Jaket',700),('Fashion','Topi',120),
('Dapur','Wajan',380),('Dapur','Spatula',90),('Dapur','Rice cooker',1100);""",
  awal="SELECT * FROM omzet_produk;",
  solusi="""SELECT kategori, produk, omzet, peringkat FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY kategori ORDER BY omzet DESC) AS peringkat
  FROM omzet_produk
) WHERE peringkat <= 2
ORDER BY kategori, peringkat;""",
  pyspark="""w = Window.partitionBy("kategori").orderBy(F.desc("omzet"))
hasil = (df.withColumn("peringkat", F.row_number().over(w))
           .filter("peringkat <= 2"))""",
  catatan="Pilih fungsinya dengan sengaja: ROW_NUMBER selalu memberi tepat N baris, RANK dan DENSE_RANK bisa memberi lebih dari N kalau ada omzet yang sama."),
 dict(id="incremental", judul="Incremental load dengan watermark", level="Sedang", topik="Incremental load",
  soal="Pipeline harian hanya boleh memuat baris yang <b>berubah sejak load terakhir</b>. Waktu load terakhir disimpan di <code>etl_watermark</code> untuk tabel 'orders'. Ambil baris dari <code>src_orders</code> yang perlu dimuat. Kolom keluaran: order_id, status, updated_at.",
  setup="""CREATE TABLE src_orders(order_id INT, status TEXT, updated_at TEXT);
INSERT INTO src_orders VALUES
(1001,'SELESAI','2026-11-28 09:00'),(1002,'DIKIRIM','2026-11-30 22:15'),
(1003,'DIBAYAR','2026-12-01 01:30'),(1004,'BARU','2026-12-01 08:05'),
(1005,'BATAL','2026-11-30 23:59'),(1006,'BARU','2026-12-01 09:40');
CREATE TABLE etl_watermark(tabel TEXT, last_loaded_at TEXT);
INSERT INTO etl_watermark VALUES ('orders','2026-11-30 23:59'),('payments','2026-12-01 06:00');""",
  awal="SELECT * FROM src_orders;",
  solusi="""SELECT order_id, status, updated_at
FROM src_orders
WHERE updated_at > (SELECT last_loaded_at FROM etl_watermark
                    WHERE tabel = 'orders')
ORDER BY updated_at;""",
  pyspark="""wm = spark.table("etl_watermark").filter("tabel = 'orders'") \\
          .first()["last_loaded_at"]
baru = spark.table("src_orders").filter(F.col("updated_at") > wm)
# setelah load sukses: simpan max(updated_at) sebagai watermark baru""",
  catatan="Pakai tanda > (bukan >=) dan perbarui watermark hanya setelah load sukses. Agar baris dengan timestamp persis di batas tidak hilang, banyak tim memakai >= ditambah MERGE yang idempoten."),
 dict(id="upsert", judul="Upsert (MERGE) ke tabel target", level="Sedang", topik="Incremental load",
  soal="Gabungkan <code>stg_orders</code> ke <code>dim_orders</code>: order yang sudah ada <b>diperbarui</b>, order baru <b>ditambahkan</b>. Tampilkan isi akhir <code>dim_orders</code> (order_id, status, updated_at). Anda boleh memakai beberapa statement; hasil SELECT terakhir yang dinilai.",
  setup="""CREATE TABLE dim_orders(order_id INT PRIMARY KEY, status TEXT, updated_at TEXT);
INSERT INTO dim_orders VALUES (1001,'DIBAYAR','2026-11-29'),(1002,'BARU','2026-11-30'),(1003,'DIKIRIM','2026-11-30');
CREATE TABLE stg_orders(order_id INT, status TEXT, updated_at TEXT);
INSERT INTO stg_orders VALUES (1001,'SELESAI','2026-12-01'),(1002,'BATAL','2026-12-01'),(1004,'BARU','2026-12-01');""",
  awal="-- SQLite: INSERT ... ON CONFLICT(kolom) DO UPDATE SET ...\nSELECT * FROM dim_orders;",
  solusi="""INSERT INTO dim_orders (order_id, status, updated_at)
SELECT order_id, status, updated_at FROM stg_orders WHERE true
ON CONFLICT(order_id) DO UPDATE SET
  status = excluded.status,
  updated_at = excluded.updated_at;

SELECT * FROM dim_orders ORDER BY order_id;""",
  pyspark="""from delta.tables import DeltaTable
target = DeltaTable.forName(spark, "dim_orders")
(target.alias("t")
  .merge(stg.alias("s"), "t.order_id = s.order_id")
  .whenMatchedUpdateAll()
  .whenNotMatchedInsertAll()
  .execute())""",
  catatan="Di Fabric Lakehouse/Delta, pola ini ditulis dengan MERGE INTO. Karena hasilnya sama walau dijalankan ulang, upsert adalah cara paling umum membuat load idempoten."),
 dict(id="scd2", judul="SCD Type 2 dimensi pelanggan", level="Sulit", topik="SCD",
  soal="<code>dim_pelanggan</code> menyimpan riwayat kota (SCD2). Terapkan <code>stg_pelanggan</code>: kalau kota berubah, tutup baris aktif (valid_to = tanggal_update, is_current = 0) lalu tambah baris baru (valid_from = tanggal_update, valid_to = '9999-12-31', is_current = 1). Pelanggan baru langsung ditambahkan; yang tidak berubah dibiarkan. Tampilkan seluruh dimensi akhir: customer_id, kota, valid_from, valid_to, is_current.",
  setup="""CREATE TABLE dim_pelanggan(sk INTEGER PRIMARY KEY, customer_id INT, kota TEXT, valid_from TEXT, valid_to TEXT, is_current INT);
INSERT INTO dim_pelanggan(customer_id,kota,valid_from,valid_to,is_current) VALUES
(101,'Bandung','2025-01-01','9999-12-31',1),
(102,'Bogor','2025-01-01','2025-06-01',0),
(102,'Jakarta','2025-06-01','9999-12-31',1),
(103,'Medan','2025-01-01','9999-12-31',1);
CREATE TABLE stg_pelanggan(customer_id INT, kota TEXT, tanggal_update TEXT);
INSERT INTO stg_pelanggan VALUES
(101,'Bandung','2026-11-01'),(102,'Depok','2026-11-01'),(104,'Denpasar','2026-11-01');""",
  awal="SELECT * FROM dim_pelanggan;",
  solusi="""-- 1) tutup baris aktif yang kotanya berubah
UPDATE dim_pelanggan SET valid_to = s.tanggal_update, is_current = 0
FROM stg_pelanggan s
WHERE dim_pelanggan.customer_id = s.customer_id
  AND dim_pelanggan.is_current = 1
  AND dim_pelanggan.kota <> s.kota;

-- 2) tambah versi baru + pelanggan baru
INSERT INTO dim_pelanggan(customer_id, kota, valid_from, valid_to, is_current)
SELECT s.customer_id, s.kota, s.tanggal_update, '9999-12-31', 1
FROM stg_pelanggan s
LEFT JOIN dim_pelanggan d
  ON d.customer_id = s.customer_id AND d.is_current = 1
WHERE d.customer_id IS NULL;

SELECT customer_id, kota, valid_from, valid_to, is_current
FROM dim_pelanggan ORDER BY customer_id, valid_from;""",
  pyspark="""# Pola umum di Delta: satu MERGE dengan 'merge key' ganda
berubah = (stg.alias("s").join(dim.filter("is_current = 1").alias("d"),
           "customer_id").filter("s.kota <> d.kota").select("s.*"))
sumber = (stg.withColumn("mk", F.col("customer_id"))
          .unionByName(berubah.withColumn("mk", F.lit(None))))
(DeltaTable.forName(spark, "dim_pelanggan").alias("d")
  .merge(sumber.alias("s"), "d.customer_id = s.mk AND d.is_current = 1")
  .whenMatchedUpdate(condition="d.kota <> s.kota",
     set={"valid_to": "s.tanggal_update", "is_current": "0"})
  .whenNotMatchedInsert(values={"customer_id": "s.customer_id",
     "kota": "s.kota", "valid_from": "s.tanggal_update",
     "valid_to": "'9999-12-31'", "is_current": "1"})
  .execute())""",
  catatan="Urutan penting: tutup dulu baris lama, baru sisipkan versi baru. Setelah langkah 1, pelanggan yang berubah tidak punya baris aktif lagi, sehingga LEFT JOIN di langkah 2 otomatis menangkap pelanggan berubah sekaligus pelanggan baru."),
 dict(id="streak", judul="Login beruntun (gaps & islands)", level="Sulit", topik="Window function",
  soal="Cari setiap <b>rangkaian hari login berturut-turut</b> per pengguna. Kolom keluaran: user_id, mulai, selesai, jumlah_hari. Rangkaian satu hari juga dihitung.",
  setup="""CREATE TABLE login(user_id TEXT, tanggal TEXT);
INSERT INTO login VALUES
('u1','2026-11-01'),('u1','2026-11-02'),('u1','2026-11-03'),('u1','2026-11-05'),('u1','2026-11-06'),
('u2','2026-11-02'),('u2','2026-11-04'),('u2','2026-11-05'),('u2','2026-11-06'),('u2','2026-11-07');""",
  awal="SELECT * FROM login;",
  solusi="""WITH g AS (
  SELECT user_id, tanggal,
    julianday(tanggal) - ROW_NUMBER() OVER (
      PARTITION BY user_id ORDER BY tanggal) AS grp
  FROM login
)
SELECT user_id, MIN(tanggal) AS mulai, MAX(tanggal) AS selesai,
       COUNT(*) AS jumlah_hari
FROM g GROUP BY user_id, grp
ORDER BY user_id, mulai;""",
  pyspark="""w = Window.partitionBy("user_id").orderBy("tanggal")
hasil = (df.withColumn("grp", F.date_sub("tanggal", F.row_number().over(w)))
  .groupBy("user_id", "grp")
  .agg(F.min("tanggal").alias("mulai"), F.max("tanggal").alias("selesai"),
       F.count("*").alias("jumlah_hari")))""",
  catatan="Triknya: tanggal dikurangi nomor urut menghasilkan nilai yang sama untuk hari-hari yang berurutan. Nilai itu jadi kunci grup tiap 'pulau'."),
]

def run(setup, sql):
    con = sqlite3.connect(":memory:")
    con.executescript(setup)
    cols, rows, buf = [], [], ""
    stmts = []
    for ch in sql:
        buf += ch
        if ch == ";" and sqlite3.complete_statement(buf):
            stmts.append(buf); buf = ""
    if buf.strip(): stmts.append(buf)
    for s in stmts:
        cur = con.execute(s)
        if cur.description:
            cols = [d[0] for d in cur.description]; rows = cur.fetchall()
    return cols, [list(r) for r in rows]

def preview(setup):
    con = sqlite3.connect(":memory:"); con.executescript(setup)
    out = []
    for (t,) in con.execute("select name from sqlite_master where type='table'"):
        cur = con.execute(f"select * from {t}")
        out.append(dict(nama=t, kolom=[d[0] for d in cur.description], baris=[list(r) for r in cur.fetchall()]))
    return out

for e in EX:
    c, r = run(e["setup"], e["solusi"])
    e["harapan"] = dict(kolom=c, baris=r)
    e["tabel"] = preview(e["setup"])
    print(e["id"], c, r, file=sys.stderr)
json.dump(EX, open("exercises.json", "w"), ensure_ascii=False)
