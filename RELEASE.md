# Release Notes

Ringkasan teknis perubahan per versi ada di [CHANGELOG.md](CHANGELOG.md).

## v1.5.0 — 2026-11-28

Fokus rilis ini: **pesan tidak hilang dan tidak diproses ganda tanpa disadari**, baik saat broker restart atau mati, saat worker crash, maupun saat service dimatikan. Seluruh perubahan sudah melewati dua putaran code review independen dan diuji dengan integration test terhadap RabbitMQ, Redis, MySQL, dan PostgreSQL sungguhan.

> ⚠️ **Rilis ini memuat breaking change** walaupun nomor versinya minor. Baca [Langkah upgrade](#langkah-upgrade-dari-v140) sebelum memperbarui.

### Langkah upgrade dari v1.4.0

1. **DB adapter: tambahkan kolom `processing_at`** sebelum deploy, lalu deploy ke semua instance sekaligus:
   ```sql
   -- MySQL
   ALTER TABLE broker_messages ADD COLUMN processing_at DATETIME NULL;
   -- PostgreSQL
   ALTER TABLE broker_messages ADD COLUMN processing_at TIMESTAMP NULL;
   ```
   Disarankan juga (opsional) memperlebar `broker.worker_name` ke `VARCHAR(255)` dan menambah unique index `(worker_name, topic)`. SQL lengkapnya ada di [docs/adapter-db.md](docs/adapter-db.md#upgrade-dari-versi--v140).
2. **RabbitMQ & Redis: handler kini dipanggil paralel.** Pastikan handler aman dipanggil dari banyak goroutine. Jika butuh urutan atau perilaku lama, set `"concurrency": 1`.
3. **EventBus: tangani error dari `Emit`.** Di mode synchronous, `Emit` kini mengembalikan error jika pesan gagal dikirim dan tidak tersimpan di fallback (sebelumnya hilang diam-diam). `Emit` juga kini menghormati deadline `ctx` yang dioper.
4. **DB: arti `max_retry` berubah** menjadi jumlah retry setelah percobaan pertama (total `max_retry + 1`), sama seperti `RetryPolicy.MaxRetry`.
5. **`Disconnect()` kini menunggu handler yang sedang berjalan selesai** di semua adapter. Pastikan handler menghormati `ctx` supaya shutdown tidak tertahan.

### Added
- **RabbitMQ — batas redelivery dan failover queue.** Handler yang gagal dikirim ulang maksimal `max_redelivery` kali (default `3`), lalu dipindah ke `{worker_name}.{topic}.failed`, tidak dibuang. Kembalikan dengan `RetryFailed(ctx, topic, limit)` atau otomatis lewat `failover_retry_interval`. Set `drop_on_max_redelivery: true` jika memang ingin dibuang.
- **RabbitMQ — publisher confirm dan pesan persistent.** `Publish` baru sukses setelah broker menyimpan pesan, jadi pesan tidak hilang walaupun RabbitMQ di-restart atau crash.
- **RabbitMQ & Redis — pemrosesan paralel** dengan config `concurrency` (RabbitMQ default `pool_limit`, Redis default `10`).
- **DB — pemulihan pesan tertahan.** Pesan yang tertahan di `processing` lebih lama dari `processing_timeout` (default `5m`, misalnya karena worker crash) dicoba lagi, atau ditandai `failed` jika retry habis.
- **EventBus — `Config.PublishTimeout`** (default `5s`).
- **Integration test dengan satu perintah:** `scripts/integration-test.sh`. Panduan lengkap di [docs/testing.md](docs/testing.md).

### Changed
- `NewMessage` membuat ID berupa **UUID v7** (urut berdasarkan waktu, tidak bisa bentrok).
- `Disconnect()` di semua adapter menghentikan subscription walaupun `ctx`-nya tidak di-cancel, dan menunggu handler yang sedang berjalan. `Subscribe` setelah `Disconnect` mengembalikan error.
- `EventBus.Close()` menutup LocalBus lebih dulu, aman dipanggil berulang, dan melaporkan error dari semua broker.

### Fixed
- **Pesan hilang:** pesan RabbitMQ non-persistent hilang saat restart; `Emit` worker pool saat/setelah `Close()` bisa hilang; retry EventBus yang habis tanpa fallback membuat pesan di-ACK dan hilang.
- **Pesan diproses ganda:** dua instance DB dengan `worker_name` sama memproses pesan yang sama; registrasi worker ganda di tabel `broker`; duplikasi pesan RabbitMQ saat shutdown; ack yang hilang karena koneksi ditutup sebelum handler selesai.
- **Security:** panic di handler tidak lagi mematikan proses (sebelumnya bisa menjadi crash-loop tanpa batas di RabbitMQ), dan header `x-retry-count` dari publisher eksternal dibatasi.
- **Ketahanan koneksi:** consumer RabbitMQ pulih sendiri saat hanya channel-nya yang tertutup; channel publish dibuka ulang otomatis.
- **EventBus:** `Subscribe` kini menghormati named broker di `TopicConfig.Brokers`.
- **Lainnya:** `Publish`/`Subscribe` sebelum `Connect()` tidak lagi panic; goroutine tidak bocor setelah `Disconnect()`; timestamp DB konsisten dalam UTC.

Daftar lengkap ada di [CHANGELOG.md](CHANGELOG.md#150---2026-11-28).

---

## v1.4.0 — 2026-11-28

### Added
- **Getter koneksi adapter**: koneksi milik adapter kini bisa dipakai ulang oleh aplikasi.
  - `RedisAdapter.Client() *redis.Client`
  - `DBAdapter.DB() *gorm.DB`
  - `RabbitMQAdapter.Connection() *amqp.Connection` dan `RabbitMQAdapter.Channel() (*amqp.Channel, error)`. Koneksi RabbitMQ diganti setiap auto-reconnect, jadi panggil ulang getter-nya, jangan simpan hasilnya.
  - Semua getter mengembalikan `nil` sebelum `Connect()` pada mode non-shared.
- **Getter broker di EventBus**: `EventBus.Broker()` mengembalikan `Config.Broker`, dan `EventBus.GetBroker(name)` mengembalikan adapter bernama dari `Config.Brokers`.

### Changed
- Interface `EventBus` mendapat dua method baru (`Broker`, `GetBroker`). Kode yang hanya *memakai* EventBus tidak terpengaruh. Hanya implementasi custom/mock dari interface `EventBus` di luar library yang perlu menambahkan kedua method ini.

---

## v1.3.0 — 2026-08-25

### Added
- **Auto-reconnect RabbitMQ**: koneksi non-shared kini dipantau via `NotifyClose`; saat putus, adapter reconnect otomatis dengan exponential backoff (`reconnect_min_interval` default `1s`, `reconnect_max_interval` default `30s`).
- **Auto-reconnect Redis**: client non-shared kini dikonfigurasi dengan `MaxRetries`/backoff (`max_retries` default `5`, `min_retry_backoff` default `100ms`, `max_retry_backoff` default `5s`) sehingga command seperti `Publish` retry otomatis saat error koneksi transient. Subscription pub/sub memakai health-check ping periodik (`health_check_interval` default `15s`).

### Fixed
- **RabbitMQ publisher tidak resilient**: sebelumnya `Publish` langsung gagal permanen begitu channel/koneksi AMQP tertutup. Sekarang `Publish` menunggu reconnect (dibatasi context/deadline pemanggil) lalu otomatis retry.
- **RabbitMQ subscriber mati saat koneksi putus**: consumer sebelumnya berhenti total tanpa upaya reconnect saat koneksi AMQP putus. Sekarang consumer otomatis redeclare queue/binding dan melanjutkan konsumsi setelah broker tersambung kembali.
- **Redis subscriber goroutine leak**: `Subscribe` tidak menutup `PubSub` saat `ctx` dibatalkan, menyebabkan koneksi & goroutine background tidak pernah dilepas. Sekarang `ctx.Done()` menutup subscription dan menghentikan goroutine dengan bersih.

---

## v1.2.0 — 2026-06-20

### Added
- **Multi-broker routing**: satu topic dapat dikirim ke beberapa broker sekaligus menggunakan `Config.Brokers` (named adapters) dan `TopicConfig.Brokers []string`. Broker yang tidak terdaftar menghasilkan error eksplisit saat `Emit`.
- **Middleware per topic**: implementasikan interface `Middleware` (`BeforeHandle` / `AfterHandle`) dan daftarkan di `TopicConfig.Middleware`. Jika `BeforeHandle` mengembalikan error, handler tidak dipanggil.
- **Retry otomatis**: `TopicConfig.Retry` menerima `RetryPolicy{MaxRetry, Delay}`. Setelah semua attempt habis, pesan diteruskan ke `FallbackAdapter` dan broker menerima ACK.
- **Fallback storage**: `Config.Fallback` menerima implementasi `FallbackAdapter` (interface `Store(ctx, FailedPublish) error`). Dipanggil saat publish ke broker gagal maupun saat retry subscribe habis.
- **Asynchronous broadcast worker pool**: `Config.BroadcastWorkerCount` dan `Config.BroadcastQueueSize` mengaktifkan worker pool publish. Default (`0`) tetap synchronous untuk backward compatibility.
- `type Adapter = Broker` — type alias sehingga adapter dapat dioper ke `Config.Brokers` tanpa cast.

### Fixed
- **LocalBus goroutine leak**: goroutine worker sebelumnya hanya berhenti saat channel ditutup. Sekarang menggunakan `context` dan `sync.WaitGroup`; `Close()` menjamin semua goroutine berhenti.
- **LocalBus drain on Close**: pesan yang sudah masuk channel buffer tapi belum diproses kini diselesaikan sebelum `Close()` return sehingga tidak ada pesan yang hilang saat service restart.
- **Broadcast queue drain**: `eventBus.Close()` menunggu worker selesai (`broadcastWg.Wait()`) lalu menguras sisa antrian secara synchronous sebelum memutus koneksi broker.
- Kode mati `runAfterPublish` dan field `FallbackConfig.MaxRetry` yang tidak digunakan telah dihapus.

### Changed
- `RetryPolicy.Delay` sekarang aktif: jeda antar attempt dijalankan via `time.Sleep`. Sebelumnya field ini ada tapi tidak berdampak.

---

## v1.1.0 — 2026-06-20

### Added
- Kompatibilitas publisher dari library lain: adapter kini menerima payload dari publisher eksternal tanpa perlu wrapper khusus.
- Shared connection support untuk semua adapter — `amqp_connection`, `redis_client`, dan `db_instance` dapat dioper langsung ke config map sehingga tidak membuat koneksi baru.
- EventBus layer: routing event lokal (in-process) dan eksternal (broker) dalam satu API dengan konfigurasi per-topic (`EmitToLocal`, `EmitToBroker`, `ConsumeFromLocal`, `ConsumeFromBroker`).
- Worker pool lokal dengan buffer channel yang dapat dikonfigurasi (`WorkerPool`, `BufferSize`).

### Changed
- Dependency `streadway/amqp` diganti dengan `rabbitmq/amqp091-go` (official RabbitMQ Go client).
- Adapter RabbitMQ menggunakan connection pool; jumlah pesan bersamaan dikontrol via `pool_limit` (QoS prefetch).
- Nama queue RabbitMQ kini menggunakan format `{worker_name}.{topic}` sehingga beberapa service dapat subscribe ke topic yang sama dengan queue masing-masing.

### Fixed
- Konfigurasi `worker_name` pada adapter RabbitMQ sebelumnya tidak diterapkan ke nama queue.

---

## v1.0.0 — 2026-03-24

### Added
- Interface `Broker` dengan metode `Connect`, `Disconnect`, `Publish`, dan `Subscribe`.
- Adapter **RabbitMQ** — AMQP topic exchange.
- Adapter **Redis** — Redis Pub/Sub.
- Adapter **Database** — polling tabel SQL (MySQL & PostgreSQL via GORM) dengan dukungan retry (`max_retry`) dan interval polling (`poll_interval`).
- Factory pattern (`broker.New`) untuk registrasi dan inisialisasi adapter.
- Struct `Message` dengan field `ID`, `Topic`, `Payload`, `Headers`, dan `Timestamp`.
- Helper `broker.NewMessage` untuk membuat pesan dengan ID otomatis.
