# Adapter Database

## Cara Kerja

Adapter ini menggunakan tabel SQL sebagai message queue dengan mekanisme polling. Cocok jika Anda tidak memiliki infrastruktur RabbitMQ atau Redis, namun tetap butuh durability dan audit trail.

```
Publisher                         Database
    │                                │
    ├─ Publish("invoice.generated") ──► INSERT INTO broker_messages
    │                                │   (satu row per worker aktif)
    │                                │
Subscriber (polling tiap N detik) ──► SELECT pending WHERE worker_name = 'my-service'
    │                                │
    ├─ handler dipanggil             │
    └─ UPDATE status = 'done'       ──► UPDATE broker_messages
```

Setiap service dengan `worker_name` berbeda menerima salinan pesan sendiri (fan-out via INSERT...SELECT).

## Setup Tabel Database

Buat dua tabel berikut sebelum menggunakan adapter ini:

```sql
-- Tabel registry worker aktif per topic
CREATE TABLE broker (
    worker_name VARCHAR(255) NOT NULL,
    topic       VARCHAR(255) NOT NULL,
    description TEXT,
    status      VARCHAR(15)  NOT NULL DEFAULT 'active',
    INDEX idx_broker_topic (topic),
    UNIQUE KEY idx_broker_worker_topic (worker_name, topic)
);

-- Tabel antrian pesan
CREATE TABLE broker_messages (
    id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    worker_name   VARCHAR(255)    NOT NULL,
    topic         VARCHAR(255)    NOT NULL,
    payload       TEXT,
    status        VARCHAR(15)     NOT NULL DEFAULT 'pending',
    retry_count   INT             NOT NULL DEFAULT 0,
    error_message TEXT,
    created_at    DATETIME        NOT NULL,
    processing_at DATETIME        NULL,
    INDEX idx_bm_topic_worker_status (topic, worker_name, status)
);
```

Untuk PostgreSQL, ganti `BIGINT UNSIGNED AUTO_INCREMENT` dengan `BIGSERIAL` dan `DATETIME` dengan `TIMESTAMP`, lalu buat index di luar `CREATE TABLE` (`CREATE INDEX ...` / `CREATE UNIQUE INDEX idx_broker_worker_topic ON broker (worker_name, topic)`).

Unique index pada `broker (worker_name, topic)` mencegah registrasi ganda saat beberapa instance start bersamaan. Tanpa index ini adapter tetap aman (fan-out memakai `DISTINCT`, jadi satu `Publish` tetap menghasilkan satu pesan per `worker_name`), tapi tabel `broker` bisa berisi baris duplikat.

### Upgrade dari versi ≤ v1.4.0

Kolom `processing_at` wajib ada mulai versi ini. Tambahkan sebelum deploy:

```sql
-- MySQL
ALTER TABLE broker_messages ADD COLUMN processing_at DATETIME NULL;
-- PostgreSQL
ALTER TABLE broker_messages ADD COLUMN processing_at TIMESTAMP NULL;
```

Deploy versi baru ke **semua instance sekaligus**. Instance versi lama tidak mengisi `processing_at`, sehingga pesan yang sedang diprosesnya tidak terlindungi timeout.

Disarankan juga (tidak wajib) memperlebar `broker.worker_name` dan menambah unique index. Hapus dulu baris duplikat jika ada:

```sql
-- MySQL
ALTER TABLE broker MODIFY worker_name VARCHAR(255) NOT NULL;
ALTER TABLE broker ADD UNIQUE KEY idx_broker_worker_topic (worker_name, topic);
-- PostgreSQL
ALTER TABLE broker ALTER COLUMN worker_name TYPE VARCHAR(255);
CREATE UNIQUE INDEX idx_broker_worker_topic ON broker (worker_name, topic);
```

Pesan lama yang sudah tertahan di `processing` sebelum upgrade (`processing_at` masih `NULL`) tidak dipulihkan otomatis. Kembalikan secara manual jika perlu:

```sql
UPDATE broker_messages SET status = 'pending' WHERE status = 'processing' AND processing_at IS NULL;
```

Perlu diketahui juga: pesan lama yang berstatus `pending` dengan `retry_count = max_retry` akan mendapat satu percobaan lagi, karena arti `max_retry` berubah (lihat [Alur Status Pesan](#alur-status-pesan)).

## Instalasi Dependency

```bash
go get gorm.io/gorm
go get gorm.io/driver/mysql    # untuk MySQL
go get gorm.io/driver/postgres # untuk PostgreSQL
```

## Konfigurasi

| Key | Type | Default | Keterangan |
|---|---|---|---|
| `driver` | `string` | — | `"mysql"` atau `"postgres"` (wajib jika tidak pakai shared db) |
| `dsn` | `string` | — | Data Source Name koneksi database (wajib jika tidak pakai shared db) |
| `worker_name` | `string` | `"default-worker"` | Nama unik service ini, digunakan untuk fan-out |
| `pool_limit` | `int` | `10` | Jumlah pesan yang diambil dan diproses per polling |
| `poll_interval` | `time.Duration` | `2s` | Interval antar polling |
| `poll_interval_ms` | `int` | — | Alternatif poll_interval dalam milidetik |
| `max_retry` | `int` | `3` | Berapa kali pesan dicoba ulang setelah gagal. Total percobaan maksimal `max_retry + 1`, lalu status menjadi `failed` |
| `processing_timeout` | `time.Duration` | `5m` | Batas waktu pesan boleh berada di status `processing`. Lewat dari itu, pesan dianggap ditinggal (worker crash) dan diambil ulang |
| `db_instance` | `*gorm.DB` | — | Gunakan koneksi GORM yang sudah ada (shared connection) |

## Penggunaan Dasar

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    broker "github.com/budimanlai/go-message-broker"
    _ "github.com/budimanlai/go-message-broker/adapters/db"
)

func main() {
    b, err := broker.New("db", map[string]interface{}{
        "driver":       "mysql",
        "dsn":          "root:password@tcp(localhost:3306)/mydb?parseTime=true",
        "worker_name":  "invoice-service",
        "pool_limit":   10,
        "poll_interval": 2 * time.Second,
        "max_retry":    3,
    })
    if err != nil {
        log.Fatal(err)
    }

    if err := b.Connect(); err != nil {
        log.Fatal(err)
    }
    defer b.Disconnect()

    ctx := context.Background()

    // Subscribe — worker otomatis terdaftar di tabel broker
    b.Subscribe(ctx, "invoice.generated", func(ctx context.Context, msg broker.Message) error {
        fmt.Println("Proses invoice:", string(msg.Payload))
        return nil
    })

    // Publish
    msg := broker.NewMessage("invoice.generated", []byte(`{"invoice_id": 99}`))
    if err := b.Publish(ctx, "invoice.generated", msg); err != nil {
        log.Printf("publish error: %v", err)
    }

    // Tunggu (polling berjalan di background)
    select {}
}
```

## Menggunakan Shared Connection (GORM)

```go
import "gorm.io/gorm"

// db adalah *gorm.DB yang sudah ada di aplikasi Anda
b, err := broker.New("db", map[string]interface{}{
    "db_instance": db,
    "worker_name": "invoice-service",
})
```

## Mengambil Koneksi dari Adapter

Jika adapter membuat koneksinya sendiri (dari `driver` + `dsn`), Anda bisa mengambil `*gorm.DB`-nya untuk query aplikasi, tanpa membuka connection pool kedua:

```go
import dbadapter "github.com/budimanlai/go-message-broker/adapters/db"

b, _ := broker.New("db", map[string]interface{}{
    "driver":      "mysql",
    "dsn":         "user:pass@tcp(localhost:3306)/app?parseTime=true",
    "worker_name": "invoice-service",
})
if err := b.Connect(); err != nil {
    log.Fatal(err)
}
defer b.Disconnect()

if da, ok := b.(*dbadapter.DBAdapter); ok {
    db := da.DB() // *gorm.DB
    db.Where("status = ?", "unpaid").Find(&invoices)
}
```

Catatan:
- `DB()` mengembalikan `nil` jika dipanggil **sebelum** `Connect()` (mode non-shared). Pada mode shared, yang dikembalikan adalah instance yang Anda oper lewat `db_instance`.
- Jangan tutup koneksinya sendiri. Gunakan `b.Disconnect()`.
- `*gorm.DB` aman dipakai dari banyak goroutine dan boleh disimpan.

## Alur Status Pesan

```
pending ──► processing ──► done
   ▲            │
   │            ├──► pending  (handler error / timeout, jika retry_count ≤ max_retry)
   └────────────┘
                └──► failed   (handler error / timeout, jika retry_count > max_retry)
```

- Setiap kegagalan menambah `retry_count` dan mengisi `error_message`.
- Pesan dicoba paling banyak `max_retry + 1` kali. Setelah itu statusnya `failed` dan tidak diambil lagi. Contoh dengan `max_retry: 3`: 1 percobaan awal + 3 retry.
- Saat diambil, `processing_at` diisi waktu sekarang (UTC). Jika pesan masih `processing` setelah `processing_timeout` (misalnya service crash di tengah proses), poller berikutnya menganggapnya gagal dengan `error_message = 'processing timeout'`, lalu mengembalikannya ke `pending` atau menandainya `failed`.
- **Atur `processing_timeout` lebih lama dari waktu proses handler terlama.** Jika handler masih berjalan saat timeout lewat, pesan bisa diproses dua kali.

- Jika handler **panic**, panic di-recover dan dihitung sebagai satu percobaan gagal (`error_message = 'handler panic: ...'`). Proses tidak mati, dan pesan lain di batch yang sama tetap diproses.
- `Disconnect()` menghentikan semua subscription (walaupun `ctx`-nya tidak di-cancel), menunggu handler yang sedang berjalan selesai (ctx handler di-cancel), baru menutup koneksi. `Subscribe` setelah `Disconnect` mengembalikan error.
- `created_at` dan `processing_at` sama-sama diisi dari aplikasi dalam UTC, tidak tergantung time zone database.

Setiap pesan di-claim secara atomik (`UPDATE ... WHERE status = 'pending'`) sebelum diproses, jadi beberapa instance dengan `worker_name` yang sama (misalnya service yang di-scale horizontal) aman berjalan bersamaan tanpa memproses pesan yang sama dua kali.

Baris berstatus `done` dan `failed` tidak dihapus otomatis. Bersihkan secara berkala sesuai kebutuhan, misalnya `DELETE FROM broker_messages WHERE status IN ('done','failed') AND created_at < NOW() - INTERVAL 30 DAY` (MySQL).

## Fan-out ke Beberapa Service

Ketika dua service berbeda subscribe ke topic yang sama, setiap service menerima salinan pesannya sendiri:

```
Service A: worker_name = "invoice-service"  → subscribe "payment.completed"
Service B: worker_name = "email-service"    → subscribe "payment.completed"

Publish "payment.completed" → INSERT 2 rows:
  - worker_name="invoice-service", topic="payment.completed", status="pending"
  - worker_name="email-service",   topic="payment.completed", status="pending"
```

Ini terjadi otomatis karena adapter menggunakan INSERT...SELECT dari tabel `broker` yang berisi daftar worker aktif.

## Wire Format

Payload yang disimpan di kolom `payload` pada tabel `broker_messages` adalah **raw `msg.Payload`** — bukan wrapper JSON. Ini memudahkan debugging langsung dari database dan memungkinkan sistem lain membaca atau menulis ke tabel tersebut.
