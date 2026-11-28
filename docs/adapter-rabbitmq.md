# Adapter RabbitMQ

## Cara Kerja

Adapter ini menggunakan AMQP topic exchange bernama `eventbus`. Setiap subscriber membuat queue sendiri dengan format nama `{worker_name}.{topic}`, lalu di-bind ke exchange tersebut.

```
Publisher                     RabbitMQ
    │                             │
    ├─ Publish("order.created") ──► exchange: eventbus (type: topic)
    │                             │
    │                             ├──► queue: service-a.order.created ──► subscriber A
    │                             └──► queue: service-b.order.created ──► subscriber B
```

Setiap service dengan `worker_name` berbeda menerima salinan pesan sendiri (fan-out).

## Instalasi Dependency

```bash
go get github.com/rabbitmq/amqp091-go
```

## Konfigurasi

| Key | Type | Default | Keterangan |
|---|---|---|---|
| `url` | `string` | — | AMQP connection URL (wajib jika tidak pakai shared connection) |
| `worker_name` | `string` | `"default-worker"` | Prefix nama queue, gunakan nama service Anda |
| `pool_limit` | `int` | `10` | Jumlah pesan yang diproses bersamaan (QoS prefetch) |
| `amqp_connection` | `*amqp.Connection` | — | Gunakan koneksi AMQP yang sudah ada (shared connection) |

## Penggunaan Dasar

```go
package main

import (
    "context"
    "fmt"
    "log"

    broker "github.com/budimanlai/go-message-broker"
    _ "github.com/budimanlai/go-message-broker/adapters/rabbitmq"
)

func main() {
    b, err := broker.New("rabbitmq", map[string]interface{}{
        "url":         "amqp://user:password@localhost:5672/",
        "worker_name": "order-service",
        "pool_limit":  10,
    })
    if err != nil {
        log.Fatal(err)
    }

    if err := b.Connect(); err != nil {
        log.Fatal(err)
    }
    defer b.Disconnect()

    ctx := context.Background()

    // Publish
    msg := broker.NewMessage("order.created", []byte(`{"order_id": 123}`))
    if err := b.Publish(ctx, "order.created", msg); err != nil {
        log.Printf("publish error: %v", err)
    }

    // Subscribe
    b.Subscribe(ctx, "order.created", func(ctx context.Context, msg broker.Message) error {
        fmt.Println("Diterima:", string(msg.Payload))
        return nil
    })
}
```

## Menggunakan Shared Connection

Jika aplikasi Anda sudah memiliki koneksi AMQP, berikan langsung agar tidak membuat koneksi baru:

```go
import amqp "github.com/rabbitmq/amqp091-go"

conn, err := amqp.Dial("amqp://user:password@localhost:5672/")
if err != nil {
    log.Fatal(err)
}
defer conn.Close()

b, err := broker.New("rabbitmq", map[string]interface{}{
    "amqp_connection": conn,
    "worker_name":     "order-service",
})
```

Saat menggunakan shared connection, pemanggilan `b.Disconnect()` tidak akan menutup koneksi AMQP — tanggung jawab penutupan ada di kode yang membuat koneksi.

## Mengambil Koneksi dari Adapter

Jika adapter membuat koneksinya sendiri (dari `url`), Anda bisa memakai koneksi AMQP yang sama untuk kebutuhan lain di aplikasi (misalnya declare queue khusus atau publish ke exchange lain) tanpa dial koneksi kedua.

| Method | Return | Keterangan |
|---|---|---|
| `Connection()` | `*amqp.Connection` | Koneksi aktif saat ini (`nil` sebelum `Connect()`) |
| `Channel()` | `(*amqp.Channel, error)` | Membuka channel baru di koneksi aktif; error jika belum/tidak terhubung |

```go
import rabbitadapter "github.com/budimanlai/go-message-broker/adapters/rabbitmq"

b, _ := broker.New("rabbitmq", map[string]interface{}{
    "url":         "amqp://user:password@localhost:5672/",
    "worker_name": "order-service",
})
if err := b.Connect(); err != nil {
    log.Fatal(err)
}
defer b.Disconnect()

ra, ok := b.(*rabbitadapter.RabbitMQAdapter)
if !ok {
    log.Fatal("bukan RabbitMQ adapter")
}

ch, err := ra.Channel() // channel milik Anda, wajib di-Close
if err != nil {
    log.Fatal(err)
}
defer ch.Close()

_, err = ch.QueueDeclare("report.jobs", true, false, false, false, nil)
```

**Penting — jangan simpan `*amqp.Connection` terlalu lama.** Pada mode non-shared, adapter mengganti koneksinya dengan objek baru setiap kali auto-reconnect. Koneksi yang pernah Anda ambil bisa saja sudah tertutup. Panggil `Connection()` / `Channel()` lagi setiap kali butuh channel baru, dan buka ulang channel Anda bila channel lama tertutup (pantau dengan `ch.NotifyClose`).

Catatan lain:
- Jangan panggil `Close()` pada koneksi hasil `Connection()`. Gunakan `b.Disconnect()`.
- Channel AMQP tidak aman dipakai bersamaan dari banyak goroutine. Buka satu channel per goroutine atau per kebutuhan.

## Perilaku Subscribe

- Queue bersifat **durable** — pesan tidak hilang saat RabbitMQ restart.
- Menggunakan **manual acknowledgement** — pesan di-ack setelah handler sukses, di-nack (requeue) jika handler error.
- Jika handler error, pesan akan **direqueue** dan dicoba lagi.
- Consumer berjalan di goroutine terpisah dan berhenti otomatis saat `ctx` di-cancel.

## Wire Format

Body pesan yang dikirim ke RabbitMQ adalah **raw `msg.Payload`** (bukan wrapper JSON). Metadata seperti ID dan timestamp disimpan di AMQP message properties:

```
Body            : <isi msg.Payload — format bebas>
MessageId       : msg.ID  (opsional, bisa kosong)
Timestamp       : msg.Timestamp
ContentType     : application/json
```

Ini memungkinkan sistem lain (non-Go, non-library-ini) untuk publish ke exchange `eventbus` dan di-consume oleh library ini, maupun sebaliknya — selama format payload disepakati di level aplikasi.

Lihat [Interoperabilitas](./interop.md) untuk detail lebih lanjut.
