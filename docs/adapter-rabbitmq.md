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
| `pool_limit` | `int` | `10` | Jumlah pesan yang diambil di muka dari broker (QoS prefetch). Otomatis dinaikkan ke `concurrency` jika lebih kecil |
| `concurrency` | `int` | `= pool_limit` | Jumlah goroutine yang memproses pesan secara paralel per subscription. `1` = diproses satu per satu sesuai urutan antrian |
| `max_redelivery` | `int` | `3` | Berapa kali pesan dikirim ulang setelah handler gagal. Total percobaan maksimal `max_redelivery + 1`. `0` berarti tidak ada pengiriman ulang |
| `drop_on_max_redelivery` | `bool` | `false` | `false`: pesan yang melewati `max_redelivery` dipindah ke failover queue. `true`: pesan dibuang |
| `failover_retry_interval` | `time.Duration` | `0` | Jika `> 0`, pesan yang sudah berada di failover queue minimal selama ini otomatis dikembalikan ke antrian utama. `0` = hanya lewat `RetryFailed` |
| `reconnect_min_interval` | `time.Duration` | `1s` | Jeda awal reconnect (mode non-shared) |
| `reconnect_max_interval` | `time.Duration` | `30s` | Jeda maksimal reconnect (exponential backoff) |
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

- Queue bersifat **durable** dan pesan dikirim sebagai **persistent**, jadi pesan yang belum dikonsumsi tidak hilang saat RabbitMQ restart.
- Menggunakan **manual acknowledgement**: pesan di-ack setelah handler sukses.
- Pesan diproses **paralel** oleh `concurrency` goroutine. Urutan pemrosesan tidak terjamin, dan handler harus aman dipanggil dari banyak goroutine sekaligus. Set `concurrency: 1` jika butuh urutan.
- Jika handler error, pesan **dikirim ulang** ke queue service ini saja, maksimal `max_redelivery` kali. Jumlahnya disimpan di header `x-retry-count`. Pesan yang dikirim ulang masuk ke **belakang** antrian, dengan `MessageId`, `Timestamp`, dan body yang sama. Akibatnya, urutan pesan juga tidak terjamin begitu ada pesan yang gagal, termasuk dengan `concurrency: 1`.
- Setelah batas habis, pesan dipindah ke **failover queue** (lihat di bawah), jadi tidak ada pesan yang berputar tanpa henti dan tidak ada yang hilang.
- Jika handler **panic**, panic di-recover dan diperlakukan seperti error (ikut `max_redelivery` lalu failover). Tanpa ini, pesan yang selalu membuat panic akan mematikan service berulang kali (crash-loop), karena pesan yang belum di-ack dikembalikan broker tanpa menambah `x-retry-count`.
- `x-retry-count` dan `x-failover-retries` bisa dikirim oleh publisher mana pun, jadi nilainya dibatasi: negatif dianggap `0`, dan nilai sangat besar dibatasi supaya tidak overflow.
- Jika hanya **channel** yang tertutup sementara koneksi masih hidup (channel exception, queue dihapus, consumer di-cancel dari Management UI), consumer membuat ulang channel dan queue-nya sendiri dengan jeda backoff (`reconnect_min_interval` … `reconnect_max_interval`). Channel publish yang tertutup juga dibuka ulang otomatis.
- Jika EventBus dipakai dengan `TopicConfig.Retry`, retry ditangani EventBus dan handler adapter selalu menerima `nil`, jadi `max_redelivery` tidak terpakai.
- Saat `ctx` di-cancel, consumer berhenti mengambil pesan baru dan menunggu handler yang sedang berjalan selesai. Pesan yang sudah diambil tapi belum diproses dikembalikan ke antrian oleh broker. Handler yang gagal saat shutdown tetap dipindahkan dengan benar (redelivery/failover) tanpa menduplikasi pesan.
- `Disconnect()` menghentikan semua consumer (walaupun `ctx`-nya tidak di-cancel, dan juga pada mode shared connection), menunggu handler yang sedang berjalan selesai dan ack-nya terkirim, baru menutup channel dan koneksi. Jadi pesan yang sudah selesai diproses tidak dikirim ulang hanya karena service dimatikan. `Subscribe` setelah `Disconnect` mengembalikan error.

## Failover Queue

Pesan yang gagal terus sampai melewati `max_redelivery` **tidak dibuang**. Pesan itu dipindah ke queue durable `{worker_name}.{topic}.failed`, misalnya `payment-service.payment.created.failed`. Body, `MessageId`, dan `Timestamp`-nya tetap sama, ditambah dua header:

| Header | Isi |
|---|---|
| `x-failed-reason` | Pesan error terakhir dari handler |
| `x-failed-at` | Waktu dipindahkan (RFC 3339, UTC) |
| `x-failover-retries` | Berapa kali pesan sudah dikembalikan dari failover queue (manual maupun otomatis) |

Contoh kasus: service payment sedang down. Pesan pembayaran yang gagal 4 kali (1 + `max_redelivery: 3`) disimpan di failover queue. Setelah payment pulih, pesan-pesan itu diproses ulang dengan `RetryFailed`:

```go
ra := b.(*rabbitadapter.RabbitMQAdapter)

moved, err := ra.RetryFailed(ctx, "payment.created", 0) // 0 = semua
if err != nil {
    log.Printf("retry failed: %v", err)
}
log.Printf("%d pesan dikembalikan ke antrian", moved)
```

Pengembalian ke antrian utama bisa **manual** atau **otomatis**:

**Manual:** panggil `RetryFailed`, misalnya dari endpoint admin, cron job, atau saat health check service hilir kembali sehat.

**Otomatis:** set `failover_retry_interval`. Setiap subscription akan memindahkan pesan yang sudah berada di failover queue minimal selama interval itu:

```go
b, _ := broker.New("rabbitmq", map[string]interface{}{
    "url":                     "amqp://user:password@localhost:5672/",
    "worker_name":             "payment-service",
    "max_redelivery":          3,
    "failover_retry_interval": 5 * time.Minute,
})
```

Dengan setting di atas, pesan yang gagal saat payment down dicoba lagi kira-kira setiap 5–10 menit sampai berhasil. Pesan **tidak pernah dibuang**. Pesan yang memang rusak (misalnya payload tidak valid) akan terus berputar. Pantau header `x-failover-retries` atau jumlah pesan di failover queue, lalu tangani pesan seperti itu secara manual.

- `RetryFailed(ctx, topic, limit)` memindahkan maksimal `limit` pesan (`0` = semua yang ada saat dipanggil) kembali ke queue utama dengan jatah `max_redelivery` baru. Pesan baru dihapus dari failover queue setelah broker mengonfirmasi salinannya, jadi tidak ada pesan yang hilang di tengah jalan.
- Pesan yang gagal lagi akan kembali ke failover queue.
- `FailoverQueueName(topic)` mengembalikan nama failover queue, misalnya untuk monitoring jumlah pesannya.
- Failover queue juga bisa dikelola lewat RabbitMQ Management UI (lihat isi pesan, pindahkan, atau hapus).

Jika memang ingin pesan dibuang, set `drop_on_max_redelivery: true`. Pesan lalu di-nack tanpa requeue: masuk ke dead-letter exchange jika queue punya DLX, atau dibuang jika tidak.

## Jaminan Pesan Tidak Hilang

Adapter ini memberikan jaminan **at-least-once**: setiap pesan yang `Publish`-nya sukses akan diproses minimal sekali. Jaminan ini berlaku dalam skenario berikut, dan masing-masing sudah diuji dengan integration test:

| Skenario | Yang terjadi |
|---|---|
| RabbitMQ restart, atau mati mendadak (crash, `kill -9`) | Pesan persistent di queue durable tersimpan di disk. `Publish` memakai **publisher confirm**: `nil` baru dikembalikan setelah broker menyimpan pesan, jadi pesan yang sudah "sukses" tidak bisa hilang. |
| `Publish` saat RabbitMQ sedang mati | `Publish` menunggu reconnect lalu mengirim ulang, dibatasi `ctx` pemanggil. Jika `ctx` habis, error dikembalikan, jadi pemanggil tahu pesan **belum** terkirim. |
| Koneksi putus sebelum confirm diterima | Pesan dikirim ulang setelah reconnect. Pesan mungkin terkirim dua kali, tapi tidak hilang. |
| Worker mati saat memproses pesan (crash, deploy, OOM) | Pesan baru di-ack setelah handler selesai. Pesan yang belum di-ack, termasuk yang sudah di-prefetch, dikembalikan broker ke antrian dan diambil worker lain atau worker yang sama setelah hidup lagi. |
| Worker mati / tidak jalan sama sekali | Queue durable tetap menampung pesan sampai worker kembali. |
| Handler gagal terus (misalnya service hilir down) | Pesan dikirim ulang hingga `max_redelivery`, lalu masuk ke failover queue. Pemindahan ke queue lain baru di-ack setelah broker mengonfirmasi salinannya. |

Yang perlu diperhatikan:

1. **Handler harus idempotent.** At-least-once berarti pesan yang sama bisa diproses lebih dari sekali, misalnya jika worker mati setelah handler sukses tapi sebelum ack. Gunakan `msg.ID` (UUID v7) atau ID bisnis di payload untuk mendeteksi duplikat, terutama untuk pembayaran.
2. **Queue harus sudah ada sebelum publish.** Queue `{worker_name}.{topic}` dibuat saat subscriber pertama kali `Subscribe`. Pesan yang di-publish ke topic yang belum punya queue sama sekali dibuang oleh RabbitMQ, karena tidak ada tujuan. Setelah queue dibuat, queue tetap ada walaupun worker mati. Jalankan consumer minimal sekali sebelum publisher mulai mengirim.
3. **Tangani error dari `Publish`.** Error berarti pesan belum tersimpan di broker, jadi kirim ulang atau simpan di tempat lain. Lewat EventBus, gunakan mode synchronous dan/atau `Config.Fallback` (lihat [EventBus](./eventbus.md#fallback-storage)).
4. **`Publish` dengan `ctx` yang sudah kedaluwarsa** langsung mengembalikan error tanpa mengirim apa pun. Jika `ctx` habis saat menunggu confirm, pesan mungkin sudah tersimpan walaupun error dikembalikan (at-least-once: kirim ulang aman jika handler idempotent).
5. **Mode shared connection** (`amqp_connection`) tidak reconnect otomatis. Saat broker mati, `Publish` langsung mengembalikan error.

Untuk Redis, lihat [catatan durability](./adapter-redis.md#perilaku-subscribe): Redis Pub/Sub tidak bisa memberikan jaminan ini.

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
