# Disaster Data Aggregator - ETL dengan Python, Celery, RabbitMQ, dan Flower

**Mata kuliah:** Komputasi Berbasis Jaringan (S2 Informatika)  
**Studi kasus:** Agregasi informasi kebencanaan Indonesia  
**Pola messaging:** RabbitMQ Topic Exchange + binding + routing key  
**Pipeline:** Extract -> Transform -> Load (ETL)

## 1. Ringkasan proyek

Aplikasi mengumpulkan informasi kebencanaan dari beberapa provider, menyatukan struktur datanya, mengelompokkan indikasi kejadian yang sama, lalu menyimpan hasil ke database relasional. Celery dipakai untuk menjalankan pekerjaan secara asynchronous dan terdistribusi, RabbitMQ menjadi message broker, Celery Beat menjadwalkan ekstraksi periodik, sedangkan Flower memantau task dan worker.

Sumber data yang disiapkan:

1. **BMKG** - feed gempa terkini dalam XML. Data berisi waktu, wilayah, koordinat, magnitudo, kedalaman/potensi atau informasi dirasakan. BMKG harus dicantumkan sebagai sumber data pada aplikasi/laporan.
2. **USGS** - katalog gempa dalam GeoJSON dengan batas wilayah Indonesia dan rentang historis default 365 hari.
3. **GDELT** - metadata artikel berita kebencanaan dalam JSON; judul dan metadata teks dipakai untuk klasifikasi serta grouping. ArtList GDELT memiliki jangkauan historis yang lebih pendek daripada katalog USGS, sehingga jangan menyatakan seluruh provider mencakup satu tahun.

Perbedaan bentuk data di sini bukan hanya ekstensi file: feed sensor/kejadian BMKG, fitur geospasial USGS (titik lintang-bujur, kedalaman, magnitudo), dan teks artikel GDELT memiliki struktur serta makna data yang berbeda.

## 2. Arsitektur sistem

```mermaid
flowchart LR
    A[BMKG XML] --> E[Extract Workers]
    B[USGS GeoJSON] --> E
    C[GDELT Article JSON] --> E
    S[Celery Beat] --> R[RabbitMQ]
    E --> R
    R -->|extract.#| Q1[(Queue extract)]
    Q1 --> E
    E -->|transform.records| Q2[(Queue transform)]
    Q2 --> T[Transform Workers]
    T -->|load.records| Q3[(Queue load)]
    Q3 --> L[Load Worker]
    L --> DB[(SQLite RDBMS)]
    F[Flower Dashboard] -. monitor .-> R
    F -. task/worker status .-> E
    F -. task/worker status .-> T
    F -. task/worker status .-> L
```

Alur satu batch:

1. Celery Beat atau operator mengirim `tasks.extract_provider` ke exchange `etl.topic` dengan routing key `extract.bmkg`, `extract.usgs`, atau `extract.gdelt`.
2. Worker pada queue `extract` membaca provider dan melakukan HTTP request serta parsing XML/GeoJSON/JSON.
3. Hasil ekstraksi dikirim sebagai task `tasks.transform_batch` ke routing key `transform.records`.
4. Worker transform menstandarkan tanggal, angka, teks, kategori, dan metadata. NLP sederhana melakukan case folding, tokenisasi, stopword removal, keyword extraction, dan klasifikasi kategori.
5. Hasil transform dikirim ke routing key `load.records`.
6. Worker load menyimpan data ke SQLite dan melakukan entity matching/grouping sebelum commit.
7. Flower menerima event Celery sehingga operator dapat memantau status task, worker, retry, dan durasi.

## 3. Definisi exchange, binding, queue, dan routing

Terdapat dua exchange agar seluruh pola messaging dari proyek awal tetap dapat didemonstrasikan dalam konteks ETL:

1. `etl.topic` (tipe `topic`) untuk task ETL dan event pipeline.
2. `etl.fanout` (tipe `fanout`) untuk menyiarkan notifikasi hasil Load ke semua subscriber.

| Pola | Queue | Binding key | Fungsi |
|---|---|---|---|
| Topic utama | `extract` | `extract.#` | Membaca provider eksternal |
| Topic utama | `transform` | `transform.#` | Normalisasi, NLP sederhana, klasifikasi |
| Topic utama | `load` | `load.#` | Entity matching, grouping, SQLite |
| Topic observer | `topic_all_events` | `pipeline.#` | Mengamati seluruh event pipeline |
| Wildcard `*` | `topic_completed_events` | `pipeline.*.completed` | Mengamati tepat satu segmen tahap yang berakhir completed |
| Fan-Out | `fanout_audit` | terikat ke `etl.fanout` | Salinan event untuk audit |
| Fan-Out | `fanout_dashboard` | terikat ke `etl.fanout` | Salinan event untuk dashboard |
| Fan-Out | `fanout_alerts` | terikat ke `etl.fanout` | Salinan event untuk notifikasi |
| Benchmark | `benchmark` | `benchmark.#` | Mengukur overhead dan paralelisme queue |

Contoh routing key task: `extract.bmkg`, `extract.usgs`, `transform.records`, `load.records`. Contoh event: `pipeline.extract.completed`, `pipeline.transform.completed`, dan `pipeline.load.completed`. Binding `pipeline.#` menerima semua kedalaman segmen di bawah `pipeline`, sedangkan `pipeline.*.completed` hanya menerima tepat satu segmen di antara `pipeline` dan `completed`. Pada Fan-Out, routing key tidak digunakan untuk memilih subscriber: satu pesan disalin ke semua queue yang terikat pada exchange tersebut. Worker `events` mengonsumsi seluruh queue subscriber dan membuat pemrosesan event terlihat di Flower.

## 4. Proses ETL

### Extract

- BMKG XML: parser `xml.etree.ElementTree` membaca elemen gempa.
- USGS GeoJSON: parser membaca `features`, `properties`, serta `geometry.coordinates`.
- GDELT JSON: parser membaca `articles`, judul, URL, domain, bahasa, dan waktu publikasi/terlihat.
- Data mentah membawa `provider`, `source_id`, `event_time`, `title`, `description`, `location`, koordinat jika tersedia, magnitudo, `data_kind`, URL sumber, dan payload asli.

### Transform

- Standarisasi timestamp ke UTC ISO-8601 dan normalisasi numerik.
- Pembersihan teks (lowercase, pembersihan URL/tanda baca, normalisasi spasi).
- Tokenisasi, stopword removal, dan ekstraksi delapan kata kunci paling sering.
- Klasifikasi berbasis kata kunci ke kategori `earthquake`, `flood`, `landslide`, `volcano`, `tsunami`, `storm`, atau `other`.
- Penentuan severity gempa berdasarkan magnitudo (low, moderate, high).
- Deduplikasi dalam satu batch berdasarkan provider + source_id.
- Entity matching lintas sumber: (a) jarak koordinat <= 35 km dan selisih waktu <= 30 menit; (b) lokasi hasil gazetteer sama dan selisih waktu <= 24 jam; atau (c) kemiripan judul >= 0,80 dalam jendela waktu yang ditentukan. Aturan ini heuristik untuk demonstrasi dan perlu dievaluasi/ditingkatkan untuk penggunaan operasional.

### Load

Database SQLite memiliki tiga tabel utama:

- `records`: data tiap rekaman provider, metadata ETL, keywords, payload mentah, dan `group_id`.
- `event_groups`: ringkasan kelompok kejadian hasil entity matching, waktu pertama/terakhir, dan jumlah rekaman pendukung.
- `batch_runs`: status setiap batch dari Extract, Transform, hingga Load, termasuk jumlah record dan ringkasan hasil penyimpanan.

Constraint unik `(provider, source_id)` mencegah rekaman yang sama dimuat berulang ketika Celery Beat mengekstrak feed periodik.

## 4.5 Notebook untuk sumber kode dan demonstrasi

- `ETL_Kebencanaan_Source_Code.ipynb` berisi seluruh modul Python inti di dalam sel `%%writefile`. Jalankan sel dari atas ke bawah untuk merekonstruksi file `.py` pada working directory notebook. Sel-sel tersebut menimpa file yang namanya sama, jadi simpan perubahan lokal terlebih dahulu.
- `ETL_Kebencanaan_Demo.ipynb` merupakan notebook demonstrasi untuk melihat struktur provider, hasil transform, menjalankan task, membaca statistik database, dan benchmark.
- Untuk mengaktifkan kernel notebook pada lingkungan lokal, jalankan `pip install -r requirements-notebook.txt`, lalu buka notebook menggunakan JupyterLab atau ekstensi Jupyter di Visual Studio Code.

## 5. Menjalankan dengan Docker Compose (disarankan)

Prasyarat: Docker Desktop/Docker Engine dan Docker Compose aktif.

### Langkah 1 - buka folder project

```bash
cd etl_kebencanaan_celery
```

### Langkah 2 - build dan jalankan service

```bash
docker compose up -d --build
```

Service yang aktif: RabbitMQ, lima kelompok Celery worker (extract, transform, load, benchmark, events), Celery Beat, dan Flower.

### Langkah 3 - inisialisasi database

```bash
docker compose run --rm cli init-db
```

### Langkah 4 - uji demo offline terlebih dahulu

```bash
docker compose run --rm cli demo --wait
```

Mode demo tidak memerlukan internet/API key. Data fixture diberi label `DEMO` dan **bukan kejadian bencana sungguhan**. Hasil yang diharapkan: empat rekaman fixture masuk dan dikelompokkan menjadi sekitar dua kelompok kejadian (hasil dapat dipengaruhi perubahan aturan matching).

### Langkah 5 - lihat hasil Load

```bash
docker compose run --rm cli stats
```

### Langkah 6 - jalankan ekstraksi live

```bash
docker compose run --rm cli run-once --providers bmkg usgs gdelt --wait --timeout 180
```

Koneksi internet diperlukan. Apabila salah satu provider sedang tidak tersedia, periksa log task/worker; provider lain tetap dapat dieksekusi secara terpisah:

```bash
docker compose run --rm cli run-once --providers usgs --wait --timeout 180
```

### Langkah 7 - akses dashboard monitoring

- Flower: http://localhost:5555
- RabbitMQ Management: http://localhost:15672
- RabbitMQ login default project: `etluser` / `etlpass`

Pastikan worker `events` sudah online sebelum demo dimulai (cek `docker compose logs worker_events`). Di Flower, tunjukkan worker `extract`, `transform`, `load`, `benchmark`, `events`, task succeeded/failed, dan event subscriber. Di RabbitMQ Management, tunjukkan exchange `etl.topic` dan `etl.fanout`, queue, serta binding key.

### Langkah 8 - benchmark

```bash
docker compose run --rm cli benchmark --records 5000 --batch-size 250 --timeout 180
```

Hasil disimpan pada `data/benchmark_result.json`. Bandingkan `sequential_seconds` dengan `celery_rabbitmq_seconds`, throughput, dan `speedup_ratio`. Angka tidak ditentukan di muka: catat hasil aktual dari mesin presentasi. Jika distributed time lebih besar, jelaskan overhead serialisasi, publish/consume RabbitMQ, dan ukuran dataset yang belum cukup besar untuk menutup overhead.

## 6. Menjalankan secara lokal tanpa Docker untuk kode Python

1. Jalankan RabbitMQ dengan plugin management. Pastikan user dan password di `RABBITMQ_URL` sesuai.
2. Buat virtual environment dan install paket:

```bash
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
```

3. Ubah `RABBITMQ_URL` pada environment sesuai server RabbitMQ lokal. Default lokal adalah `amqp://guest:guest@localhost:5672//`.
4. Buka terminal terpisah:

```bash
python worker.py --queue extract --concurrency 2
python worker.py --queue transform --concurrency 2
python worker.py --queue load --concurrency 1
python worker.py --queue benchmark --concurrency 2
python worker.py --queue events --concurrency 2
celery -A celery_app:app beat -l INFO
celery -A celery_app:app flower --port=5555
```

5. Terminal lain untuk mengirim job:

```bash
python cli.py init-db
python cli.py demo --wait
python cli.py stats
python cli.py run-once --providers bmkg usgs gdelt --wait --timeout 180
```

## 7. Periodic scheduling

Celery Beat terkonfigurasi secara default sebagai berikut:

| Provider | Interval default | Routing key |
|---|---:|---|
| BMKG | 15 menit | `extract.bmkg` |
| USGS | 6 jam | `extract.usgs` |
| GDELT | 30 menit | `extract.gdelt` |

Jadwal dapat disesuaikan melalui `BMKG_INTERVAL_MINUTES` dan `GDELT_INTERVAL_MINUTES`. USGS menggunakan jadwal enam jam untuk mengurangi permintaan katalog historis. Beat hanya menjadwalkan ekstraksi; setiap job kemudian memicu transform dan load secara asynchronous.

## 8. Monitoring dan troubleshooting

```bash
docker compose ps
docker compose logs -f worker_extract
docker compose logs -f worker_transform
docker compose logs -f worker_load
docker compose logs -f beat
docker compose logs -f flower
```

Masalah umum:

- **Worker tidak tersambung:** cek status RabbitMQ dan URL broker di environment setiap service.
- **Flower kosong:** pastikan worker aktif dan `worker_send_task_events=True` tetap ada di konfigurasi.
- **API timeout/HTTP error:** uji satu provider (`--providers usgs`) dan lihat log worker; task ekstraksi HTTP memiliki retry terbatas.
- **Tidak ada artikel GDELT:** query atau API provider dapat berubah; hasil kosong tidak berarti pipeline rusak.
- **SQLite locked:** pastikan hanya satu service load worker yang aktif untuk demo ini. Untuk konkurensi write lebih tinggi, pindah ke PostgreSQL.
- **Data demo tercampur data live:** hapus file `data/disaster_aggregator.db` saat seluruh service dihentikan, lalu jalankan `init-db` kembali. Jangan hapus database jika ingin mempertahankan arsip.

## 9. Rancangan uji dan evaluasi

### Uji fungsional

| ID | Skenario | Hasil yang diharapkan |
|---|---|---|
| F-01 | Jalankan `demo --wait` | Fixture melewati Extract, Transform, Load |
| F-02 | Dua fixture gempa dengan waktu/koordinat berdekatan | Ditempatkan pada `group_id` yang sama |
| F-03 | Fixture gempa dan banjir | Kategori dan kelompok kejadian berbeda |
| F-04 | Jalankan demo dua kali | Constraint unik melewati duplikasi provider/source_id |
| F-05 | Pantau Flower | Task terlihat pada status received/started/succeeded |
| F-06 | Jalankan provider nyata | Data tersimpan dengan nama provider dan sumber data |

### Benchmark

Lakukan minimal tiga kali pengukuran dengan ukuran dataset yang meningkat (misalnya 1.000, 5.000, dan 10.000 records). Catat:

- ukuran dataset dan batch;
- jumlah worker dan concurrency;
- waktu transform sinkron;
- waktu transform melalui Celery/RabbitMQ;
- throughput records/detik;
- speedup ratio;
- CPU/RAM bila tersedia.

Rumus throughput: `jumlah_record / waktu_detik`.  
Rumus speedup: `waktu_sekuensial / waktu_Celery`.  
Speedup > 1 berarti pipeline Celery lebih cepat pada konfigurasi uji tersebut; speedup < 1 tetap merupakan temuan yang perlu dianalisis, bukan disembunyikan.

## 10. Keterbatasan dan pengembangan berikutnya

- BMKG endpoint di project ini adalah feed gempa terkini, bukan arsip satu tahun.
- USGS merupakan sumber historis utama dengan jendela default 365 hari dan batas wilayah Indonesia; hasil maksimum dibatasi parameter `USGS_LIMIT`.
- GDELT ArtList digunakan untuk penemuan artikel baru dan tidak menjadi sumber katalog historis satu tahun.
- NLP bersifat rule-based/keyword-based, bukan model bahasa besar atau model klasifikasi terlatih.
- Entity matching masih heuristik; perlu validasi manual, normalisasi geonama lebih baik, threshold evaluasi precision/recall, serta data latih jika dijadikan sistem operasional.
- SQLite cukup untuk demonstrasi RDBMS lokal. Sistem produksi sebaiknya menggunakan PostgreSQL/PostGIS, observabilitas, retry/dead-letter policy, authentication, secret management, dan mekanisme backup.

## 11. Struktur file

```text
etl_kebencanaan_celery/
├── celery_app.py          # Celery app, Topic Exchange, queues, Celery Beat
├── tasks.py               # Task Extract, Transform, Load, benchmark
├── providers.py           # Reader/parser BMKG XML, USGS GeoJSON, GDELT JSON
├── transform.py           # Preprocessor dan NLP sederhana
├── database.py            # Entity matching, grouping, SQLite feeder
├── cli.py                 # Perintah menjalankan pipeline
├── client.py              # Client menu interaktif
├── broker.py              # Entry point broker CLI
├── worker.py              # Launcher worker berdasarkan queue
├── benchmark.py           # Benchmark sinkron dan Celery
├── ETL_Kebencanaan_Demo.ipynb
├── ETL_Kebencanaan_Source_Code.ipynb  # seluruh modul .py dalam sel %%writefile
├── tests/                 # Pengujian unit offline
├── Dockerfile
├── docker-compose.yml
└── data/                  # Database dan hasil benchmark
```

## 12. Sumber data dan referensi teknis

- BMKG Data Gempa Bumi: https://www.bmkg.go.id/data/gempabumi
- USGS Earthquake Catalog API: https://earthquake.usgs.gov/fdsnws/event/1/
- GDELT DOC API: https://api.gdeltproject.org/api/v2/doc/doc
- Celery task routing: https://docs.celeryq.dev/en/stable/userguide/routing.html
- Celery periodic tasks: https://docs.celeryq.dev/en/stable/userguide/periodic-tasks.html
- Flower: https://flower.readthedocs.io/

**Atribusi:** tampilkan BMKG sebagai sumber data pada demo dan laporan ketika rekaman BMKG digunakan.
