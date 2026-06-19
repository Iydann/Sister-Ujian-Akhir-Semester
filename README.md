# UAS Sistem Terdistribusi - Pub-Sub Log Aggregator

Abdullah Adiwarman Wildan - 11231001 - Sistem Paralel Terdistribusi Kelas A

Sistem log aggregator terdistribusi berbasis FastAPI, Redis, PostgreSQL, dan Docker Compose. Sistem menerima event melalui API, memasukkannya ke queue Redis, lalu dua worker memproses event secara konkuren dengan idempotent consumer dan deduplication persisten.

## Arsitektur

```text
publisher -> aggregator API -> Redis broker -> worker_1 / worker_2 -> PostgreSQL
```

Service:

| Service | Fungsi |
| --- | --- |
| `aggregator` | API `/publish`, `/events`, dan `/stats` |
| `worker_1`, `worker_2` | Consumer queue Redis dan pemroses dedup transaksional |
| `broker` | Redis queue internal |
| `storage` | PostgreSQL untuk event unik, statistik, dan dedup store |
| `publisher` | Simulator 20.000 event dengan 30% duplikasi |

## Menjalankan

Pada mesin yang membutuhkan mode build kompatibel:

```bash
DOCKER_BUILDKIT=0 COMPOSE_DOCKER_CLI_BUILD=0 docker compose up -d --build
```

Jika Docker buildx sudah sesuai, cukup:

```bash
docker compose up -d --build
```

Aggregator tersedia di:

```text
http://localhost:8080
```

## Endpoint

| Endpoint | Method | Keterangan |
| --- | --- | --- |
| `/publish` | `POST` | Menerima single event atau batch event |
| `/events?topic=...` | `GET` | Menampilkan event unik yang sudah diproses |
| `/stats` | `GET` | Menampilkan received, unique processed, duplicate dropped, topics, dan uptime |

Contoh publish:

```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "sensor/suhu",
    "event_id": "demo-001",
    "timestamp": "2026-06-19T10:00:00Z",
    "source": "manual-demo",
    "payload": {"value": 30}
  }'
```

Lihat statistik:

```bash
curl http://localhost:8080/stats
```

## Menjalankan Publisher Simulator

Publisher mengirim 20.000 event dalam batch 500, terdiri dari 14.000 event unik dan 6.000 event duplikat.

```bash
DOCKER_BUILDKIT=0 COMPOSE_DOCKER_CLI_BUILD=0 docker compose up -d --build publisher
```

Pantau queue:

```bash
docker compose exec -T broker redis-cli llen event_queue
```

## Test

Pastikan service inti berjalan:

```bash
DOCKER_BUILDKIT=0 COMPOSE_DOCKER_CLI_BUILD=0 docker compose up -d --build storage broker aggregator worker_1 worker_2
```

Jalankan test:

```bash
./venv/bin/pytest -q tests
```

Hasil verifikasi lokal:

```text
14 passed in 3.94s
```

## Persistensi

Data dedup tersimpan di PostgreSQL melalui named volume `pg_data`. Selama volume tidak dihapus, event dengan `(topic, event_id)` yang sudah pernah diproses tetap akan dikenali sebagai duplikat meskipun container aplikasi di-recreate.

Volume:

| Volume | Fungsi |
| --- | --- |
| `pg_data` | Data PostgreSQL dan dedup store |
| `broker_data` | Data internal Redis |

## Laporan dan Demo

Laporan lengkap ada di `report.md`.

Link video demo: [https://youtu.be/xKSi3XdifQQ]
Link Repo: [https://github.com/Iydann/Sister-Ujian-Akhir-Semester]