# go-message-broker

Library Go untuk message broker dengan interface yang seragam. Mendukung multiple backend (RabbitMQ, Redis, Database) sehingga Anda dapat mengganti infrastruktur tanpa mengubah kode aplikasi.

## Instalasi

```bash
go get github.com/budimanlai/go-message-broker
```

## Konsep Dasar

Library ini terdiri dari dua lapisan:

- **Broker** — interface tingkat rendah untuk publish dan subscribe pesan ke backend tertentu.
- **EventBus** — layer tingkat tinggi di atas Broker yang mendukung multi-broker routing, middleware, retry otomatis, fallback storage, dan asynchronous worker pool.

## Adapter yang Tersedia

| Adapter | Import Path | Keterangan |
|---|---|---|
| RabbitMQ | `adapters/rabbitmq` | AMQP topic exchange |
| Redis | `adapters/redis` | Redis Pub/Sub |
| Database | `adapters/db` | Polling tabel SQL (MySQL / PostgreSQL) |

### Koneksi Putus & Reconnect

Adapter RabbitMQ dan Redis (mode non-shared, yaitu dibuat dari `url`/`addr`, bukan dari koneksi/client yang sudah ada) otomatis mendeteksi koneksi terputus dan mencoba tersambung kembali ke broker, baik untuk publisher maupun subscriber:

- **RabbitMQ** — memantau `NotifyClose` pada koneksi AMQP. Saat putus, adapter reconnect dengan exponential backoff (default 1s–30s, dapat diatur lewat config `reconnect_min_interval` / `reconnect_max_interval`). Publish yang gagal karena koneksi putus akan menunggu reconnect lalu otomatis dicoba ulang (dibatasi oleh context/deadline pemanggil). Consumer yang terputus akan otomatis mendeklarasikan ulang queue/binding dan melanjutkan konsumsi setelah tersambung kembali.
- **Redis** — memakai reconnect & resubscribe bawaan `go-redis` untuk Pub/Sub, ditambah `MaxRetries`/backoff (default 5x, 100ms–5s, dapat diatur lewat config `max_retries`, `min_retry_backoff`, `max_retry_backoff`) untuk command seperti `Publish`, serta health-check ping periodik pada subscription (default 15s, config `health_check_interval`).

Untuk mode shared (koneksi/client dibuat dan dikelola sendiri oleh aplikasi), reconnect adalah tanggung jawab pemanggil karena adapter tidak memiliki URL/kredensial untuk redial.

### Memakai Ulang Koneksi

Koneksi bisa dibagi ke dua arah:

- **Aplikasi → adapter**: oper koneksi yang sudah ada lewat config (`amqp_connection`, `redis_client`, `db_instance`).
- **Adapter → aplikasi**: ambil koneksi milik adapter lewat getter: `RabbitMQAdapter.Connection()` / `Channel()`, `RedisAdapter.Client()`, `DBAdapter.DB()`. Dari EventBus, adapter bisa diambil kembali dengan `Broker()` dan `GetBroker(name)`.

```go
if ra, ok := b.(*redisadapter.RedisAdapter); ok {
    ra.Client().Set(ctx, "key", "value", 0)
}
```

## Fitur EventBus

| Fitur | Keterangan |
|---|---|
| Multi-broker routing | Satu topic dapat dikirim ke beberapa broker sekaligus |
| Middleware | `BeforeHandle` / `AfterHandle` per topic |
| Retry otomatis | `RetryPolicy` dengan `MaxRetry` dan `Delay` per topic |
| Fallback storage | Simpan pesan yang gagal ke storage custom |
| Worker pool | Publish asynchronous dengan jumlah worker yang dapat dikonfigurasi |
| Local bus | Pemrosesan in-process tanpa broker eksternal |

## Struktur Direktori

```
go-message-broker/
├── broker.go          # Interface Broker dan type alias Adapter
├── message.go         # Struct Message dan konstruktor
├── handler.go         # Type Handler (func)
├── factory.go         # Registry dan factory untuk adapter
├── adapters/
│   ├── rabbitmq/      # Adapter RabbitMQ (AMQP)
│   ├── redis/         # Adapter Redis Pub/Sub
│   └── db/            # Adapter Database (MySQL/PostgreSQL)
├── eventbus/
│   ├── eventbus.go    # EventBus — routing lokal + broker
│   ├── localbus.go    # LocalBus — worker pool in-process
│   ├── middleware.go  # Interface Middleware
│   ├── retry.go       # RetryPolicy
│   ├── fallback.go    # FallbackAdapter, FallbackConfig, FailedPublish
│   └── worker.go      # Broadcast worker pool
└── examples/
    ├── eventbus_pub/  # Contoh publisher
    └── eventbus_sub/  # Contoh subscriber
```

## Testing

```bash
# Unit test (tidak butuh service eksternal)
go test -race ./...

# Integration test terhadap RabbitMQ, Redis, MySQL, dan PostgreSQL sungguhan.
# Service dinyalakan otomatis di Docker (port non-default) lalu dimatikan lagi.
scripts/integration-test.sh
```

Panduan lengkap, termasuk cara manual, daftar env `GMB_*`, peringatan untuk test yang me-restart container, dan cara membaca hasil, ada di [docs/testing.md](docs/testing.md).

## License

MIT
