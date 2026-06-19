# Laporan UAS Sistem Terdistribusi

## Pub-Sub Log Aggregator Terdistribusi dengan Idempotent Consumer, Deduplication, dan Transaksi/Kontrol Konkurensi

Nama: Abdullah Adiwarman Wildan 

NIM: 11231001

Mata kuliah: Sistem Paralel dan Terdistribusi

Repository: [https://github.com/Iydann/Sister-Ujian-Akhir-Semester]

Video demo: [https://youtu.be/xKSi3XdifQQ]

---

## 1. Ringkasan Sistem

Proyek ini membangun sistem log aggregator berbasis publish-subscribe yang berjalan di Docker Compose. Sistem menerima event JSON melalui API `POST /publish`, memasukkan event ke broker Redis, lalu memprosesnya menggunakan dua worker consumer paralel. Hasil pemrosesan disimpan di PostgreSQL sebagai dedup store persisten. Tujuan utama sistem adalah memastikan event dengan pasangan `(topic, event_id)` yang sama hanya diproses sekali meskipun event dikirim berulang, masuk dalam batch yang sama, atau diperebutkan oleh beberapa worker.

Komponen utama sistem adalah:

| Komponen | Teknologi | Peran |
| --- | --- | --- |
| `aggregator` | FastAPI, SQLAlchemy async | API publish, query event, dan statistik |
| `worker_1`, `worker_2` | Python async worker | Consumer Redis queue dan pemroses dedup transaksional |
| `broker` | Redis 7 Alpine | Queue internal `event_queue` |
| `storage` | PostgreSQL 16 Alpine | Penyimpanan event unik, statistik, dan dedup constraint |
| `publisher` | Python, HTTPX | Simulator 20.000 event dengan 30% duplikasi |

Arsitektur ini memenuhi pola distributed system karena komponen berjalan sebagai proses dan container berbeda, berkomunikasi melalui jaringan Compose, dan perlu menangani concurrency, partial failure, retry, duplikasi pesan, serta persistensi data.

---

## 2. Arsitektur dan Alur Data

```text
publisher
   |
   | HTTP POST /publish
   v
aggregator API ----> Redis broker/event_queue ----> worker_1
      |                                      \----> worker_2
      |                                                |
      | GET /events, GET /stats                        |
      v                                                v
                 PostgreSQL: processed_events, stats
```

Alur sistem:

1. Publisher atau client mengirim event tunggal atau batch ke `POST /publish`.
2. Aggregator memvalidasi skema event menggunakan Pydantic.
3. Event valid dimasukkan ke Redis list `event_queue` dan counter `stats:received` dinaikkan.
4. Worker mengambil event dari Redis dengan `BRPOP`.
5. Worker membuka transaksi database.
6. Worker mencoba insert ke tabel `processed_events`.
7. PostgreSQL menerapkan unique constraint `(topic, event_id)`.
8. Jika insert berhasil, `unique_processed` dinaikkan.
9. Jika terjadi conflict, event dianggap duplikat dan `duplicate_dropped` dinaikkan.
10. Transaksi commit, sehingga insert event dan update statistik terjadi sebagai satu unit kerja.

Desain ini memakai delivery model at-least-once. Redis queue dan HTTP publish dapat menghasilkan pesan berulang, tetapi idempotent consumer di worker membuat efek akhirnya tetap konsisten.

---

## 3. Model Event dan API

### 3.1 Model Event

Format event minimal:

```json
{
  "topic": "sensor/suhu",
  "event_id": "evt-123",
  "timestamp": "2026-06-19T10:00:00Z",
  "source": "publisher-simulator",
  "payload": {
    "value": 42
  }
}
```

Makna field:

| Field | Fungsi |
| --- | --- |
| `topic` | Nama kanal atau kategori event |
| `event_id` | Identitas unik event dari source |
| `timestamp` | Waktu kejadian event dalam format ISO 8601 |
| `source` | Identitas pengirim event |
| `payload` | Isi log/event dalam bentuk JSON object |

### 3.2 Endpoint

| Endpoint | Method | Fungsi |
| --- | --- | --- |
| `/publish` | `POST` | Menerima single event atau batch event |
| `/events?topic=...` | `GET` | Mengambil daftar event unik yang sudah diproses, opsional filter topic |
| `/stats` | `GET` | Mengambil `received`, `unique_processed`, `duplicate_dropped`, ringkasan topic, dan uptime |

Contoh response `/stats` setelah pengujian lokal:

```json
{
  "received": 40669,
  "unique_processed": 23930,
  "duplicate_dropped": 16739,
  "topics": {
    "sensor/suhu": 7779,
    "tx/payment": 7792,
    "log/auth": 7724
  },
  "uptime_seconds": 5.12
}
```

Nilai `unique_processed + duplicate_dropped = received`, sehingga statistik pemrosesan konsisten setelah queue kosong.

---

## 4. Desain Idempotency dan Deduplication

Idempotency diterapkan pada sisi consumer, bukan hanya pada API. Hal ini penting karena event yang sudah diterima API masih dapat muncul lebih dari sekali di queue akibat retry, batch berisi item duplikat, atau skenario crash/restart. Kunci idempotency sistem adalah pasangan `(topic, event_id)`.

Tabel `processed_events` memiliki constraint:

```python
UniqueConstraint("topic", "event_id", name="_topic_event_uc")
```

Worker menggunakan PostgreSQL upsert pattern:

```sql
INSERT INTO processed_events (...)
VALUES (...)
ON CONFLICT (topic, event_id) DO NOTHING;
```

Jika dua worker memproses event yang sama secara bersamaan, database menjadi pihak yang menentukan pemenang secara atomik. Satu transaksi berhasil melakukan insert, transaksi lain mendapatkan `rowcount = 0` dan mencatat event sebagai duplikat. Dengan demikian deduplication tidak bergantung pada pengecekan manual seperti "SELECT dulu lalu INSERT", yang rentan race condition.

Dedup store bersifat persisten karena data PostgreSQL disimpan pada named volume `pg_data`. Saat container aplikasi di-recreate, tabel `processed_events` tetap ada. Pengujian lokal juga menunjukkan efek persistensi: ketika simulator 20.000 event dijalankan pada volume yang sudah berisi run sebelumnya, jumlah duplikat bertambah lebih besar dari 30% karena sebagian `(topic, event_id)` lama masih tersimpan dan ditolak kembali oleh constraint.

---

## 5. Transaksi dan Kontrol Konkurensi

Bagian paling penting pada sistem ini adalah pemrosesan worker:

```python
async with AsyncSessionLocal() as session:
    async with session.begin():
        cursor = await session.execute(insert_stmt.on_conflict_do_nothing(...))
        if cursor.rowcount > 0:
            await session.execute(update(Stats).values(unique_processed=Stats.unique_processed + 1))
        else:
            await session.execute(update(Stats).values(duplicate_dropped=Stats.duplicate_dropped + 1))
```

Setiap event diproses dalam transaction boundary yang sama antara insert event dan update statistik. Jika insert event berhasil tetapi update statistik gagal, transaksi dibatalkan sehingga sistem tidak meninggalkan state setengah selesai. Jika insert terkena conflict, update `duplicate_dropped` tetap terjadi dalam transaksi yang sama.

Isolation level yang digunakan adalah default PostgreSQL, yaitu `READ COMMITTED`. Pilihan ini cukup untuk desain ini karena correctness utama tidak bergantung pada pembacaan snapshot kompleks, melainkan pada unique constraint dan atomic upsert di database. Lost update pada statistik dihindari dengan ekspresi SQL `Stats.unique_processed + 1` dan `Stats.duplicate_dropped + 1`, bukan read-modify-write di memori aplikasi. Dengan pola tersebut, beberapa worker dapat menaikkan counter tanpa saling menimpa.

Race condition diuji melalui 10 request konkuren yang mengirim event sama. Hasil yang diharapkan adalah 1 event unik dan 9 duplikat, sesuai test `test_09_concurrency_race_condition`.

---

## 6. Reliability, Failure Handling, dan Ordering

Sistem mengasumsikan at-least-once delivery. Publisher dapat mengirim duplikat, client dapat melakukan retry, dan worker dapat memproses event yang sama lebih dari sekali. Keamanan sistem tidak berasal dari mencegah duplikasi di jaringan, melainkan dari membuat pemrosesan duplikat tidak menghasilkan efek ganda.

Failure mode utama dan mitigasinya:

| Failure mode | Dampak | Mitigasi |
| --- | --- | --- |
| Publisher mengirim event duplikat | Event sama masuk queue beberapa kali | Unique constraint `(topic, event_id)` |
| Dua worker mengambil event sama | Race saat insert | `ON CONFLICT DO NOTHING` dalam transaksi |
| Aggregator restart | API sementara tidak tersedia | Compose restart/recreate, data tetap di Postgres |
| Worker restart | Queue tertunda diproses | Worker lain tetap berjalan, dedup tetap persisten |
| Container storage direcreate | Risiko kehilangan data jika tanpa volume | Named volume `pg_data` |
| Event out-of-order | Urutan tampilan tidak selalu sama dengan urutan kejadian | Event membawa `timestamp`; total ordering tidak diwajibkan |

Ordering total tidak dipaksakan karena log aggregator lebih membutuhkan uniqueness dan durability daripada global order. Redis list memberi urutan praktis untuk queue, tetapi beberapa worker paralel dapat membuat completion order berbeda. Untuk analisis log, timestamp event tetap disimpan sehingga ordering dapat dilakukan saat query atau analisis lanjutan.

---

## 7. Docker Compose, Persistensi, dan Keamanan Lokal

Docker Compose mendefinisikan lima service: `storage`, `broker`, `aggregator`, `worker_1`, `worker_2`, dan `publisher`. Service `storage` dan `broker` memiliki healthcheck sehingga aggregator/worker menunggu dependensi siap.

Persistensi:

| Volume | Dipakai oleh | Fungsi |
| --- | --- | --- |
| `pg_data` | PostgreSQL | Menyimpan tabel `processed_events` dan `stats` |
| `broker_data` | Redis | Menyediakan penyimpanan internal Redis |

Keamanan jaringan:

1. Hanya `aggregator` yang expose port ke host: `8080:8080`.
2. PostgreSQL dan Redis tidak publish port ke host, hanya dapat diakses lewat network Compose.
3. Tidak ada dependency ke layanan eksternal publik saat runtime.
4. Image aggregator menggunakan non-root user `appuser`.

Instruksi menjalankan:

```bash
DOCKER_BUILDKIT=0 COMPOSE_DOCKER_CLI_BUILD=0 docker compose up -d --build
```

Catatan: pada mesin verifikasi lokal, Docker Compose membutuhkan mode kompatibilitas di atas karena buildx yang tersedia lebih lama dari versi yang diminta Compose.

---

## 8. Hasil Pengujian dan Metrik

### 8.1 Integration Test

Pengujian dijalankan dengan service inti aktif:

```bash
./venv/bin/pytest -q tests
```

Hasil:

```text
14 passed in 3.94s
```

Cakupan test:

| Area | Bukti test |
| --- | --- |
| Validasi skema event valid dan invalid | `test_01`, `test_02`, `test_03` |
| Endpoint `/stats` dan `/events` | `test_04`, `test_05`, `test_06` |
| Batch publish | `test_07` |
| Idempotency dan dedup | `test_08`, `test_duplicate_events_inside_one_batch_are_dropped` |
| Konkurensi/race condition | `test_09_concurrency_race_condition` |
| Stress kecil | `test_10_stress_test_small_batch` |
| Event ID sama pada topic berbeda | `test_same_event_id_on_different_topics_is_not_duplicate` |
| Konsistensi statistik | `test_stats_balance_after_queue_drained` |
| Filter topic | `test_topic_filter_returns_only_requested_topic` |

### 8.2 Metrik Simulator Publisher

Simulator `publisher/main.py` membuat:

| Metrik rancangan publisher | Nilai |
| --- | --- |
| Total event dikirim | 20.000 |
| Event unik baru dalam pool | 14.000 |
| Event duplikat dalam pool | 6.000 |
| Rasio duplikasi | 30% |
| Ukuran batch HTTP | 500 event |
| Topic acak | `sensor/suhu`, `log/auth`, `tx/payment` |

Pada verifikasi lokal, sebelum menjalankan publisher ulang, volume sudah berisi data dari run sebelumnya:

```json
{"received":20432,"unique_processed":14412,"duplicate_dropped":6020}
```

Setelah publisher mengirim 20.000 event lagi dan Redis queue kosong:

```json
{"received":40432,"unique_processed":23707,"duplicate_dropped":16725}
```

Delta run tersebut:

| Metrik delta | Nilai |
| --- | --- |
| Received bertambah | 20.000 |
| Unique processed bertambah | 9.295 |
| Duplicate dropped bertambah | 10.705 |
| Konsistensi akhir | `23707 + 16725 = 40432` |

Duplicate delta lebih besar dari 6.000 karena dedup store PostgreSQL masih menyimpan event dari run sebelumnya. Hal ini justru menjadi bukti bahwa deduplication bersifat persisten lintas recreate/restart container aplikasi.

---

## 9. Pembahasan Teori Bab 1-13

### T1 - Karakteristik Sistem Terdistribusi dan Trade-off Pub-Sub Aggregator

Sistem ini memiliki karakteristik utama sistem terdistribusi: concurrency, tidak adanya global clock tunggal, potensi partial failure, dan komunikasi melalui jaringan antar proses. Aggregator, worker, Redis, PostgreSQL, dan publisher berjalan sebagai service terpisah di Docker Compose. Pemisahan ini memberi scalability dan separation of concerns, tetapi menambah kompleksitas karena event dapat tertunda, dikirim ulang, atau diproses paralel oleh worker berbeda. Dalam desain pub-sub log aggregator, trade-off utamanya adalah throughput dan decoupling dibanding kesederhanaan. Publisher tidak perlu mengetahui worker mana yang memproses event, cukup mengirim ke endpoint aggregator. Sebaliknya, sistem harus memiliki dedup store dan transaction boundary yang kuat agar duplikasi tidak menghasilkan side effect ganda. Karakter ini sesuai dengan pembahasan Coulouris et al. (2012) bahwa distributed system tampak sebagai satu sistem bagi pengguna, tetapi secara internal terdiri dari komponen independen yang harus berkoordinasi melalui komunikasi jaringan.

### T2 - Alasan Memilih Publish-Subscribe dibanding Client-Server

Arsitektur publish-subscribe dipilih karena workload log aggregation bersifat asinkron dan event-driven. Pada model client-server biasa, publisher akan lebih terikat pada proses pemrosesan: request mungkin menunggu proses dedup, storage, dan analisis selesai. Dengan pub-sub, penerimaan event dan pemrosesan event dipisahkan. Aggregator cukup menerima event dan memasukkannya ke broker, sementara worker memproses queue sesuai kapasitas. Desain ini cocok untuk lonjakan log karena broker menjadi buffer. Jika traffic naik, worker dapat ditambah tanpa mengubah publisher. Kekurangannya adalah konsistensi menjadi eventual: setelah `POST /publish` sukses, event belum tentu langsung muncul di `/events` karena masih berada di queue. Oleh karena itu endpoint `/stats` dan logging worker penting untuk observability. Menurut Coulouris et al. (2012), pemilihan arsitektur terdistribusi perlu mempertimbangkan coupling, komunikasi, dan pola interaksi. Untuk log aggregator, loose coupling lebih bernilai daripada response sinkron penuh.

### T3 - At-Least-Once, Exactly-Once, dan Idempotent Consumer

Sistem ini menggunakan pendekatan at-least-once delivery. Artinya, event yang sama boleh diterima lebih dari sekali, tetapi sistem harus tetap menghasilkan state akhir yang benar. Exactly-once delivery secara praktis sulit dicapai di sistem terdistribusi karena kegagalan dapat terjadi setelah sender mengirim tetapi sebelum acknowledgment diterima, atau setelah consumer melakukan side effect tetapi sebelum status selesai tersimpan. Karena itu, implementasi lebih realistis adalah membuat consumer idempotent. Dalam proyek ini, worker boleh melihat event yang sama berkali-kali, tetapi hanya insert pertama yang berhasil karena PostgreSQL menolak duplikasi `(topic, event_id)`. Event berikutnya dihitung sebagai duplicate dropped. Pola ini menggeser masalah dari "mencegah pesan duplikat di jaringan" menjadi "membuat pemrosesan duplikat aman". Pembahasan reliability dan fault tolerance pada Coulouris et al. (2012) mendukung pendekatan ini karena sistem terdistribusi harus mengantisipasi retry, crash, dan komunikasi yang tidak sempurna.

### T4 - Penamaan Topic dan Event ID untuk Dedup

Deduplication memakai composite identity `(topic, event_id)`, bukan hanya `event_id`. Alasannya, dua sumber atau domain berbeda dapat memakai format event ID serupa, sedangkan topic memberi namespace. Misalnya `sensor/suhu` dan `tx/payment` boleh sama-sama memiliki `evt-100`, tetapi keduanya merepresentasikan event berbeda. Unique constraint pada `(topic, event_id)` membuat collision lebih kecil dibanding hanya memakai satu field. Topic memakai format hierarkis seperti `sensor/suhu`, `log/auth`, dan `tx/payment`, sehingga mudah dibaca dan difilter melalui endpoint `/events?topic=...`. Event ID sebaiknya dibuat collision-resistant oleh publisher, misalnya UUID, ULID, atau kombinasi source dan monotonic counter. Pada simulator saat ini digunakan `evt-{i}` karena tujuan pengujian adalah menghasilkan duplikasi terkontrol. Coulouris et al. (2012) menekankan pentingnya naming dalam distributed system karena nama menjadi dasar identifikasi resource dan koordinasi antar komponen.

### T5 - Ordering Praktis dengan Timestamp dan Batasannya

Ordering pada sistem ini bersifat praktis, bukan total ordering global. Event menyimpan `timestamp` ISO 8601 dari publisher, sedangkan Redis list memberi urutan antrean masuk. Namun karena worker berjalan paralel, urutan selesai diproses tidak selalu sama dengan urutan event diterima. Hal ini dapat diterima untuk log aggregator karena kebutuhan utama adalah menyimpan event unik secara benar, bukan menjalankan state machine yang wajib total order. Jika analisis membutuhkan urutan, data dapat diurutkan berdasarkan `timestamp`, `id` database, atau tambahan monotonic counter dari source. Batasannya, timestamp antar mesin dapat berbeda karena clock skew, sehingga timestamp saja tidak boleh dipakai sebagai bukti kausalitas mutlak. Coulouris et al. (2012) membahas bahwa waktu pada sistem terdistribusi tidak sederhana karena tidak ada clock global yang sempurna. Karena itu desain ini menyimpan timestamp untuk observasi dan audit, tetapi correctness dedup tetap bergantung pada identity dan transaksi database.

### T6 - Failure Modes dan Mitigasi

Failure modes yang dipertimbangkan meliputi duplikasi akibat retry, worker crash, aggregator restart, storage restart, dan container recreate. Duplikasi ditangani oleh dedup store PostgreSQL. Worker crash tidak menghapus constraint yang sudah tersimpan, sehingga event yang pernah diproses tidak akan diproses ulang setelah worker hidup kembali. Aggregator restart hanya memengaruhi ketersediaan API sementara, bukan data yang sudah tersimpan. Storage memakai named volume `pg_data`, sehingga data tetap ada saat container aplikasi dihapus atau dibuat ulang. Broker Redis juga berjalan sebagai service internal dengan volume, tetapi durability utama tetap berada pada PostgreSQL. Mitigasi terhadap race condition adalah transaksi dan `ON CONFLICT DO NOTHING`. Mitigasi terhadap service belum siap adalah healthcheck Compose pada Postgres dan Redis. Ini sejalan dengan konsep fault tolerance pada Coulouris et al. (2012), yaitu sistem harus tetap memberi perilaku yang dapat diterima meskipun sebagian komponen mengalami kegagalan.

### T7 - Eventual Consistency pada Aggregator

Sistem ini menerapkan eventual consistency. Setelah client mendapat response dari `POST /publish`, event baru dijamin sudah diterima dan masuk queue, tetapi belum tentu sudah muncul di `/events`. Worker perlu mengambil event dari Redis, membuka transaksi, melakukan insert, dan commit. Dalam kondisi normal delay ini kecil; dalam kondisi traffic tinggi, queue dapat menumpuk sementara. Konsistensi akhirnya dicapai ketika queue kosong dan semua event sudah diklasifikasikan menjadi unique processed atau duplicate dropped. Idempotency dan deduplication membuat eventual state tetap benar meskipun event datang berulang atau out-of-order. Ini penting karena tanpa dedup, eventual consistency dapat menghasilkan data akhir yang salah, misalnya satu log tercatat berkali-kali. Coulouris et al. (2012) menjelaskan bahwa sistem terdistribusi sering memilih model konsistensi yang sesuai dengan kebutuhan aplikasi. Untuk log aggregation, eventual consistency lebih masuk akal daripada memblokir publisher sampai semua processing selesai.

### T8 - Desain Transaksi: ACID, Isolation, dan Lost Update

Transaksi digunakan pada worker saat memproses satu event. Atomicity tercapai karena insert event dan update statistik berada dalam satu blok `session.begin()`. Consistency dijaga oleh schema database, terutama unique constraint `(topic, event_id)`. Isolation menggunakan default PostgreSQL `READ COMMITTED`. Level ini cukup karena conflict utama diselesaikan oleh constraint atomik, bukan oleh hasil pembacaan yang harus serializable. Durability disediakan oleh PostgreSQL dan named volume `pg_data`. Lost update pada statistik dihindari dengan update berbentuk ekspresi SQL `counter = counter + 1`, sehingga increment terjadi di database dan bukan di variabel lokal aplikasi. Jika dua worker menaikkan counter bersamaan, database mengelola update tersebut sebagai operasi transaksional. Coulouris et al. (2012) menempatkan transaksi sebagai mekanisme penting untuk menjaga correctness saat operasi terdistribusi dan konkuren dapat saling berinteraksi.

### T9 - Kontrol Konkurensi: Locking, Unique Constraint, dan Upsert

Kontrol konkurensi utama pada sistem ini adalah optimistic conflict resolution melalui unique constraint dan upsert. Worker tidak memakai distributed lock eksplisit karena lock tambahan dapat menjadi bottleneck dan single point of coordination. Sebaliknya, semua worker boleh mencoba insert event yang sama, lalu PostgreSQL menentukan hanya satu yang berhasil. Pola ini sederhana, scalable, dan dekat dengan prinsip idempotent write. Jika insert berhasil, worker mencatat `PROCESSED`; jika conflict, worker mencatat `DUPLICATE DROPPED`. Test concurrency mengirim 10 request berisi event yang sama secara paralel dan mengecek bahwa hanya satu event menjadi unique processed sementara sisanya duplicate dropped. Ini membuktikan bahwa correctness tidak bergantung pada timing worker. Dalam istilah Coulouris et al. (2012), kontrol konkurensi harus mencegah interleaving operasi menghasilkan state tidak konsisten. Pada proyek ini, interleaving aman karena database constraint menjadi serialization point untuk identity event.

### T10 - Orkestrasi, Keamanan Lokal, Persistensi, dan Observability

Docker Compose menjadi mekanisme orkestrasi lokal. Ia mendefinisikan service, dependency, healthcheck, environment variable, port mapping, dan named volume. Keamanan jaringan dibuat sederhana: hanya aggregator yang membuka port ke host, sedangkan Redis dan PostgreSQL hanya tersedia di network Compose. Persistensi ditempatkan pada volume `pg_data` sehingga dedup store aman saat container aplikasi dihapus atau dibuat ulang. Observability disediakan melalui log worker yang membedakan `PROCESSED` dan `DUPLICATE DROPPED`, endpoint `/stats`, serta endpoint `/events`. `/stats` menampilkan jumlah event diterima, event unik, event duplikat, distribusi topic, dan uptime aggregator. Ini berhubungan dengan bab web systems dan coordination pada Coulouris et al. (2012): service terdistribusi harus dapat dioperasikan, dipantau, dan dikoordinasikan agar perilakunya dapat dibuktikan saat demo maupun pengujian.

---

## 10. Rencana Demo Video

Urutan demo yang disarankan:

1. Jelaskan arsitektur `aggregator`, `worker`, `broker`, `storage`, dan `publisher`.
2. Tunjukkan `docker-compose.yml`, Dockerfile, model `ProcessedEvent`, dan unique constraint.
3. Jalankan Compose:

```bash
DOCKER_BUILDKIT=0 COMPOSE_DOCKER_CLI_BUILD=0 docker compose up -d --build
```

4. Buka `http://localhost:8080/stats`.
5. Kirim single event dengan `curl` dan lihat event muncul di `/events`.
6. Kirim event yang sama beberapa kali dan tunjukkan `duplicate_dropped` naik.
7. Jalankan test:

```bash
./venv/bin/pytest -q tests
```

8. Jalankan publisher simulator 20.000 event:

```bash
DOCKER_BUILDKIT=0 COMPOSE_DOCKER_CLI_BUILD=0 docker compose up -d --build publisher
```

9. Pantau queue dan stats:

```bash
docker compose exec -T broker redis-cli llen event_queue
curl http://localhost:8080/stats
```

10. Recreate aggregator/worker dan tunjukkan data tetap ada:

```bash
docker compose up -d --force-recreate aggregator worker_1 worker_2
curl http://localhost:8080/stats
```

11. Jelaskan bahwa Postgres dan Redis tidak expose port ke host, hanya aggregator yang expose `8080`.

---

## 11. Kesimpulan

Sistem berhasil mengimplementasikan log aggregator terdistribusi dengan pola pub-sub, broker internal, dedup store persisten, transaksi database, dan consumer idempotent. Correctness dedup tidak bergantung pada urutan pesan atau timing worker, melainkan pada unique constraint `(topic, event_id)` dan upsert atomik di PostgreSQL. Pengujian lokal menunjukkan 14 integration tests lulus, termasuk validasi schema, batch publish, idempotency, concurrency race, stress kecil, dan konsistensi statistik.

Keputusan desain utama adalah menerima model at-least-once delivery dan membuat consumer idempotent. Pendekatan ini realistis untuk sistem terdistribusi karena retry, crash, dan duplikasi pesan lebih mudah dikelola melalui transaksi dan constraint daripada mencoba menjamin exactly-once delivery end-to-end.

---

## Daftar Pustaka

Coulouris, G., Dollimore, J., Kindberg, T., & Blair, G. (2012). *Distributed systems: Concepts and design* (5th ed.). Addison-Wesley.
