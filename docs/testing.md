# Panduan Testing

Panduan ini menjelaskan cara menjalankan unit test dan integration test go-message-broker terhadap service sungguhan (RabbitMQ, Redis, MySQL, PostgreSQL). Ditujukan untuk developer dan tim audit/code review, baik manusia maupun AI agent.

## Ringkasan

| Jenis | Perintah | Butuh service? |
|---|---|---|
| Unit test | `go test -race ./...` | Tidak |
| Integration test (otomatis) | `scripts/integration-test.sh` | Ya, dinyalakan otomatis lewat Docker |
| Integration test (manual) | `go test -p 1 -race -tags integration ./...` + env `GMB_*` | Ya, disiapkan sendiri |

Integration test memakai build tag `integration`, jadi **tidak ikut berjalan** pada `go test ./...` biasa.

## Prasyarat

- Go sesuai versi di `go.mod`.
- Docker dengan Docker Compose v2 (`docker compose version`).
- Port berikut kosong di mesin lokal: `25672`, `35672`, `26379`, `23306`, `25432`. Port ini sengaja berbeda dari port default, jadi RabbitMQ/Redis/MySQL/PostgreSQL lain yang sudah berjalan tidak terganggu.
- Akses internet saat pertama kali, untuk menarik image `rabbitmq:3-management`, `redis:7`, `mysql:8`, `postgres:16`.

## Cara Cepat (disarankan)

```bash
scripts/integration-test.sh
```

Script ini:

1. Menyalakan keempat service dari [`docker-compose.test.yml`](../docker-compose.test.yml) dan menunggu sampai semuanya healthy.
2. Mengisi env `GMB_*` (lihat tabel di bawah).
3. Menjalankan `go vet` (dengan dan tanpa tag `integration`).
4. Menjalankan `go test -p 1 -race -count=1 -tags integration -v` untuk semua package.
5. Menampilkan ringkasan jumlah PASS / FAIL / SKIP / DATA RACE, plus daftar test yang di-skip.
6. Mematikan dan menghapus container (`docker compose down -v`), juga saat test gagal atau dihentikan dengan Ctrl+C.

Exit code script sama dengan exit code `go test`: `0` berarti semua lulus.

Variasi:

```bash
# Hanya satu package
scripts/integration-test.sh ./adapters/rabbitmq/

# Hanya test tertentu (regex untuk -run)
RUN='NoLoss' scripts/integration-test.sh ./adapters/rabbitmq/

# Biarkan container tetap hidup setelah test (untuk investigasi)
KEEP=1 scripts/integration-test.sh
docker compose -f docker-compose.test.yml down -v   # matikan setelah selesai
```

Selama container hidup, RabbitMQ Management UI bisa dibuka di <http://localhost:35672> (user/password `guest`/`guest`) untuk melihat queue, termasuk failover queue `*.failed`.

## Cara Manual

Pakai cara ini jika ingin menjalankan perintah satu per satu, atau memakai service yang sudah ada.

```bash
# 1. Nyalakan service
docker compose -f docker-compose.test.yml up -d --wait

# 2. Arahkan test ke service tersebut
export GMB_RABBIT_URL='amqp://guest:guest@localhost:25672/'
export GMB_REDIS_ADDR='localhost:26379'
export GMB_MYSQL_DSN='root:pass@tcp(localhost:23306)/gmb?parseTime=true'
export GMB_PG_DSN='postgres://postgres:pass@localhost:25432/gmb?sslmode=disable'
export GMB_RABBIT_CONTAINER='gmb-test-rabbit'   # untuk test restart/crash broker
export GMB_REDIS_CONTAINER='gmb-test-redis'     # untuk test reconnect Redis

# 3. Jalankan test
go test -p 1 -race -count=1 -tags integration -v ./...

# 4. Matikan service
docker compose -f docker-compose.test.yml down -v
```

### Variabel environment

| Variabel | Dipakai oleh | Jika tidak diset |
|---|---|---|
| `GMB_RABBIT_URL` | `adapters/rabbitmq`, `eventbus` | Test RabbitMQ dan EventBus di-skip |
| `GMB_REDIS_ADDR` | `adapters/redis`, `eventbus` | Test Redis dan EventBus di-skip |
| `GMB_MYSQL_DSN` | `adapters/db` (subtest `mysql`) | Subtest MySQL di-skip |
| `GMB_PG_DSN` | `adapters/db` (subtest `postgres`) | Subtest PostgreSQL di-skip |
| `GMB_RABBIT_CONTAINER` | Test restart/crash RabbitMQ | 4 test di-skip (lihat di bawah) |
| `GMB_REDIS_CONTAINER` | Test reconnect Redis | 1 test di-skip |

DSN MySQL **wajib** memakai `parseTime=true`.

Test DB membuat tabel `broker` dan `broker_messages` sendiri (`CREATE TABLE IF NOT EXISTS`). Setiap test memakai topic dan `worker_name` unik, jadi data antar-test tidak saling bentrok dan database tidak perlu dikosongkan.

### Mengapa `-p 1`

Beberapa test me-restart atau mematikan paksa container broker. Tanpa `-p 1`, package lain yang berjalan bersamaan ikut kehilangan koneksi dan gagal secara acak.

### Mengapa `-count=1`

Supaya Go tidak memakai hasil test dari cache. Hasil integration test bergantung pada service eksternal, jadi harus selalu dijalankan ulang.

## ⚠️ Peringatan: test yang me-restart container

Test berikut menjalankan `docker restart` atau `docker restart -t 0` (setara crash/`kill -9`) pada container yang namanya diset di `GMB_RABBIT_CONTAINER` / `GMB_REDIS_CONTAINER`:

| Package | Test |
|---|---|
| `adapters/rabbitmq` | `ReconnectAfterBrokerRestart`, `MessagesSurviveBrokerRestart`, `NoLoss_BrokerKilled`, `NoLoss_PublishDuringBrokerCrash` |
| `adapters/redis` | `ReconnectAfterBrokerRestart` |

**Jangan pernah** mengisi kedua variabel itu dengan container production, staging, atau container lokal yang dipakai aplikasi lain. Gunakan hanya container `gmb-test-*` dari `docker-compose.test.yml`. Jika variabel tidak diset, test tersebut otomatis di-skip.

## Membaca Hasil

- **`ok`** per package dan `FAIL: 0` berarti semua test yang berjalan lulus.
- **SKIP bukan berarti lulus.** Test di-skip jika env yang dibutuhkan tidak diset. Untuk audit penuh, pastikan ringkasan menunjukkan `SKIP: 0`. Dengan `scripts/integration-test.sh` semua env sudah diset, jadi seharusnya tidak ada yang di-skip.
- **`WARNING: DATA RACE`** berarti ada data race, walaupun test-nya sendiri lulus. Ini harus dianggap temuan.
- **Stack trace `handler panic` di log itu normal.** Beberapa test sengaja membuat handler panic untuk memastikan panic di-recover. Panic yang sudah di-recover dicatat lengkap dengan stack trace-nya. Yang menandakan masalah adalah test berstatus `FAIL` atau proses test berhenti dengan `panic:` di level paling atas.
- Log seperti `connection lost`, `reconnect attempt failed`, atau `moved to failover queue` juga normal: itu output dari skenario gagal yang memang sedang diuji.
- Hasil acuan saat dokumen ini ditulis: **105 PASS, 0 FAIL, 0 SKIP, 0 DATA RACE**. Durasi sekitar 1–2 menit, sebagian besar untuk test restart RabbitMQ.

## Apa Saja yang Diuji

Integration test ada di file `*_integration_test.go` (build tag `integration`).

### RabbitMQ (`adapters/rabbitmq`)

| Area | Test |
|---|---|
| Publish/subscribe dasar | `PublishSubscribe`, `FanOutPerWorkerName`, `SubscribeBeforeConnect` |
| Retry dan failover | `HandlerErrorRequeues`, `MaxRedeliveryMovesToFailover` (termasuk `RetryFailed`), `DropOnMaxRedelivery`, `AutoRetryFailover` |
| Paralel vs berurutan | `ParallelProcessing`, `SequentialProcessingKeepsOrder` |
| Shared connection dan getter | `SharedConnectionAndGetters` |
| `Disconnect` | `DisconnectStopsConsumerOnSharedConnection`, `DisconnectWaitsForInFlightAck` |
| Pesan tidak hilang | `MessagesSurviveBrokerRestart`, `NoLoss_BrokerKilled`, `NoLoss_PublishDuringBrokerCrash`, `NoLoss_WorkerCrash`, `ReconnectAfterBrokerRestart` |
| Panic dan shutdown | `HandlerPanicGoesToFailover`, `FailureDuringShutdownNoDuplicate` |
| Channel tertutup (koneksi masih hidup) | `ConsumerResumesAfterChannelLevelClose`, `PublishReopensClosedChannel` |
| Context | `PublishWithCancelledCtxSendsNothing` |

### Redis (`adapters/redis`)

| Area | Test |
|---|---|
| Publish/subscribe dan `Client()` | `PublishSubscribeAndClient`, `SharedClient` |
| Lifecycle | `ContextCancelStopsSubscriber`, `DisconnectStopsSubscriber`, `ReconnectAfterBrokerRestart` |
| Paralel vs berurutan | `ParallelProcessing`, `SequentialProcessingKeepsOrder` |
| Panic | `HandlerPanicDoesNotStopSubscriber` |

### Database (`adapters/db`), dijalankan untuk MySQL dan PostgreSQL

| Area | Test |
|---|---|
| Publish/subscribe dan fan-out | `PublishSubscribe`, `FanOut`, `DuplicateRegistrationsNoDuplicateMessages` |
| Retry dan status `failed` | `RetryStopsAtMaxRetry`, `MaxRetryZeroStillProcessesOnce`, `HandlerPanicCountsAsFailure` |
| Pesan tertahan (`processing_timeout`) | `RecoverStaleProcessing` |
| Banyak instance, `worker_name` sama | `SameWorkerNoDuplicateProcessing` |
| Shared instance dan lifecycle | `SharedInstance`, `DisconnectStopsPolling` |
| Skema yang disarankan (unique index), banyak instance `Subscribe` bersamaan | `ConcurrentSubscribeWithUniqueIndex` (memakai database terpisah `gmb_unique` yang dibuat otomatis) |

### EventBus (`eventbus`)

| Area | Test |
|---|---|
| Routing ke beberapa named broker (RabbitMQ + Redis) dan getter | `EventBusMultiBroker` |

Perilaku EventBus lainnya (routing, retry, fallback, worker pool, `Close`) diuji di unit test dengan mock broker, jadi tidak butuh service.

## Menulis Integration Test Baru

- Tambahkan `//go:build integration` di baris pertama file.
- Ambil koneksi dari env `GMB_*`, dan `t.Skip` jika env tidak diset. Jangan hardcode alamat.
- Pakai topic, `worker_name`, dan key yang unik per test (helper `uniq(...)` / `shortWorker(...)` di masing-masing package), supaya test bisa dijalankan berulang di database/broker yang sama tanpa dibersihkan.
- Tutup adapter dengan `t.Cleanup` (helper `newConnected` sudah melakukannya).
- Test yang me-restart container wajib membaca nama container dari `GMB_RABBIT_CONTAINER` / `GMB_REDIS_CONTAINER` dan skip jika kosong.
- Hindari `time.Sleep` sebagai satu-satunya sinkronisasi. Gunakan polling dengan batas waktu (`waitFor`, `waitUntil`, `recv`) supaya test tidak flaky di mesin yang lambat.
- Untuk regression test sebuah bug, pastikan test **gagal** di kode sebelum perbaikan dan **lulus** sesudahnya.

## Troubleshooting

| Gejala | Penyebab dan solusi |
|---|---|
| `port is already allocated` saat `up` | Port test dipakai proses lain. Hentikan proses itu, atau sesuaikan port di `docker-compose.test.yml` beserta env `GMB_*`. |
| Container sisa run sebelumnya (`gmb-test-*` sudah ada) | `docker compose -f docker-compose.test.yml down -v` |
| Semua test di-skip | Env `GMB_*` tidak terbaca. Pastikan di-`export` di shell yang sama dengan `go test`, atau pakai script. |
| `parseTime` / error scan `time.Time` di MySQL | DSN MySQL belum memakai `?parseTime=true`. |
| Test RabbitMQ timeout setelah restart | Mesin lambat sehingga RabbitMQ butuh waktu lebih lama untuk hidup kembali. Ulangi dengan `RUN=<nama test>`. Jika konsisten gagal, laporkan sebagai temuan beserta log-nya. |
| `docker: command not found` di test restart | Test restart memanggil CLI `docker`, jadi `docker` harus ada di `PATH` proses `go test`. |
