# Changelog

Semua perubahan penting pada project ini dicatat di file ini.

Format mengikuti [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), dan project ini memakai [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Penjelasan lengkap dan contoh penggunaan setiap rilis ada di [RELEASE.md](RELEASE.md).

## [Unreleased]

## [1.5.0] - 2026-11-28

Rilis ini memuat breaking change (ditandai **Breaking**) walaupun nomor versinya minor, supaya module path tetap `github.com/budimanlai/go-message-broker` tanpa `/v2`. Baca langkah upgrade di [RELEASE.md](RELEASE.md#v150--2026-11-28) sebelum memperbarui.

### Added
- DB: kolom `processing_at` dan config `processing_timeout` (default `5m`). Pesan yang tertahan di `processing` lebih lama dari timeout (misalnya karena worker crash) dikembalikan ke `pending`, atau ditandai `failed` jika retry sudah habis.
- DB: status `failed` untuk pesan yang sudah melebihi `max_retry`.
- RabbitMQ: config `max_redelivery` (default `3`). Pesan yang handler-nya gagal dikirim ulang maksimal sebanyak itu (dihitung di header `x-retry-count`).
- RabbitMQ: failover queue `{worker_name}.{topic}.failed`. Pesan yang melewati `max_redelivery` dipindah ke sana (default), lengkap dengan header `x-failed-reason` dan `x-failed-at`. Config `drop_on_max_redelivery: true` untuk membuangnya.
- RabbitMQ: `RabbitMQAdapter.RetryFailed(ctx, topic, limit)` untuk memproses ulang pesan di failover queue, dan `FailoverQueueName(topic)`.
- RabbitMQ: config `failover_retry_interval` untuk mengembalikan pesan dari failover queue secara otomatis. Header `x-failover-retries` mencatat berapa kali pesan sudah dikembalikan.
- RabbitMQ: publisher confirm. `Publish` baru mengembalikan `nil` setelah broker menyimpan pesan. Pemindahan pesan untuk redelivery dan failover juga menunggu confirm sebelum pesan asli di-ack.
- EventBus: `Config.PublishTimeout` (default `5s`, sebelumnya hardcoded).
- RabbitMQ dan Redis: config `concurrency` untuk jumlah goroutine pemroses per subscription (RabbitMQ default `pool_limit`, Redis default `10`). `concurrency: 1` memproses satu per satu sesuai urutan.
- Integration test (build tag `integration`) untuk semua adapter dan EventBus terhadap RabbitMQ, Redis, MySQL, dan PostgreSQL sungguhan, termasuk skenario restart broker.
- `docker-compose.test.yml`, `scripts/integration-test.sh`, dan panduan `docs/testing.md` untuk menjalankan integration test dengan satu perintah.
- Godoc untuk tipe dan fungsi publik di root package.

### Changed
- **Breaking (DB):** tabel `broker_messages` wajib punya kolom `processing_at`. Lihat bagian upgrade di `docs/adapter-db.md`.
- DB: `max_retry` kini berarti jumlah retry *setelah* percobaan pertama (total `max_retry + 1` percobaan), sama seperti `RetryPolicy.MaxRetry` di EventBus. Sebelumnya total percobaan = `max_retry`, dan `max_retry: 0` membuat pesan tidak pernah diproses.
- **Breaking (RabbitMQ, Redis):** pesan kini diproses paralel secara default. Handler harus aman dipanggil dari banyak goroutine, dan urutan tidak terjamin. Set `concurrency: 1` untuk perilaku lama (satu per satu).
- RabbitMQ: handler yang gagal tidak lagi di-requeue tanpa batas. Pesan yang dikirim ulang kini masuk ke belakang antrian, bukan ke depan.
- RabbitMQ: QoS prefetch otomatis minimal sebesar `concurrency`.
- Saat `ctx` di-cancel, subscriber RabbitMQ dan Redis menunggu handler yang sedang berjalan selesai.
- **Breaking (EventBus):** `Emit` dalam mode synchronous kini mengembalikan error jika publish gagal dan pesan tidak tersimpan di fallback. Sebelumnya error diabaikan dan pesan hilang tanpa jejak.
- EventBus: jika retry subscriber habis dan tidak ada fallback (atau `Store` gagal), error kini dikembalikan ke adapter, sehingga pesan tidak di-ACK dan ditangani mekanisme adapter (redelivery/failover, `retry_count`/`failed`). Sebelumnya pesan di-ACK dan hilang.
- EventBus: `Emit` ke broker yang dipanggil bersamaan dengan atau setelah `Close()` dalam mode worker pool kini publish secara synchronous. Sebelumnya pesan bisa masuk ke antrian yang sudah tidak diproses dan hilang tanpa error.
- EventBus: `Close()` kini menutup LocalBus lebih dulu (supaya pipeline local → broker tetap terkirim), aman dipanggil berulang kali, dan menggabungkan error `Disconnect` dari semua broker. Sebelumnya error named broker diabaikan.
- EventBus: `LocalBus.Emit` setelah `Close()` mengembalikan error `localbus: closed`.
- DB dan Redis: `Disconnect()` kini menghentikan semua subscription walaupun `ctx`-nya tidak di-cancel, menunggu handler yang sedang berjalan, dan `Subscribe` setelahnya mengembalikan error.
- DB: model `Broker` memakai `worker_name VARCHAR(255)` dan unique index `(worker_name, topic)`. Skema yang disarankan di `docs/adapter-db.md` ikut diperbarui (opsional untuk tabel yang sudah ada).
- `NewMessage` membuat `ID` berupa UUID v7 (sebelumnya `UnixNano` yang bisa bentrok). Menambah dependency `github.com/google/uuid`.

### Fixed
- EventBus: `Subscribe` dengan `ConsumeFromBroker` kini subscribe ke broker di `TopicConfig.Brokers`. Sebelumnya selalu memakai `Config.Broker`, sehingga topic yang hanya memakai named broker tidak pernah dikonsumsi.
- EventBus: error dari `Subscribe` adapter dan nama broker yang tidak dikenal kini di-log, tidak lagi diabaikan diam-diam.
- EventBus: jeda `RetryPolicy.Delay` berhenti saat context dibatalkan (misalnya saat `Close`), lalu pesan diteruskan ke fallback.
- DB: dua instance dengan `worker_name` yang sama bisa memproses pesan yang sama dua kali. Pesan kini di-claim secara atomik (`pending` → `processing`) sebelum diproses.
- DB: pesan diambil berurutan berdasarkan `id`.
- DB: error saat update status/retry kini di-log.
- DB dan Redis: `Publish`/`Subscribe` sebelum `Connect()` mengembalikan error, tidak lagi panic (nil pointer).
- RabbitMQ: `Publish` kini mengirim pesan sebagai persistent. Sebelumnya pesan non-persistent, sehingga pesan yang belum dikonsumsi hilang saat RabbitMQ restart walaupun queue-nya durable.
- RabbitMQ: koneksi hasil reconnect yang selesai bersamaan dengan `Disconnect()` kini ditutup, tidak bocor.
- **Security:** panic di handler subscriber (RabbitMQ, DB, Redis, dan `RetryPolicy` EventBus) kini di-recover dan diperlakukan sebagai kegagalan. Sebelumnya satu payload yang memicu panic mematikan proses; di RabbitMQ ini menjadi crash-loop tanpa batas karena `max_redelivery` tidak pernah tercapai, dan di DB seluruh batch tertahan di `processing`.
- **Security (RabbitMQ):** nilai header `x-retry-count` / `x-failover-retries` dari publisher kini dibatasi. Nilai negatif tidak bisa lagi memberi pesan miliaran redelivery, dan penambahan tidak bisa overflow `int32`.
- RabbitMQ: pesan yang handler-nya gagal saat shutdown bisa terduplikasi (salinan retry terkirim, lalu pesan asli juga di-requeue), karena `ctx` subscriber yang sudah di-cancel dipakai untuk republish. Republish kini memakai timeout sendiri.
- RabbitMQ: `Publish` dengan `ctx` yang sudah kedaluwarsa tidak lagi mengirim pesan lalu mengembalikan error.
- RabbitMQ: consumer berhenti permanen jika hanya channel-nya yang tertutup (channel exception, queue dihapus, consumer di-cancel) sementara koneksi masih hidup. Kini consumer dibuat ulang dengan backoff. Channel publish yang tertutup juga dibuka ulang, tidak lagi membuat semua `Publish` gagal sampai koneksi putus.
- DB: registrasi worker ganda di tabel `broker` (dua instance start bersamaan) membuat setiap pesan diproses dua kali. Fan-out kini memakai `DISTINCT`, dan race di `registerWorker` ditangani.
- DB: error di tengah proses claim tidak lagi menelantarkan pesan yang sudah di-claim di `processing` (dan memotong jatah retry-nya). Pesan itu tetap diproses, atau dikembalikan ke `pending` tanpa menambah `retry_count` saat shutdown.
- DB: `created_at` kini diisi dari aplikasi dalam UTC, sama seperti `processing_at`. Sebelumnya memakai `now()` database yang mengikuti time zone session.
- EventBus: `FallbackAdapter.Store` setelah retry subscriber habis kini dibatasi `Config.PublishTimeout`, bukan selalu 5 detik.
- RabbitMQ: `Disconnect()` tidak menghentikan consumer pada mode shared connection jika `ctx`-nya tidak di-cancel, dan pada mode biasa menutup koneksi sebelum handler yang sedang berjalan sempat ack (pesan yang sudah diproses dikirim ulang). Kini `Disconnect()` menghentikan semua consumer, menunggu handler selesai, lalu menutup koneksi. `Subscribe` setelah `Disconnect` mengembalikan error.
- EventBus: `Emit` kini menghormati `ctx` pemanggil: membatasi publish synchronous, dan tidak lagi memblokir tanpa batas saat antrian worker pool penuh.
- EventBus: handler yang panic di topic dengan `Middleware` tanpa `RetryPolicy` kini tetap dilaporkan ke `AfterHandle` sebagai error.
- DB: pesan yang sudah di-claim saat `ctx` dibatalkan dikembalikan ke `pending`, tidak diproses dengan `ctx` yang sudah mati.

## [1.4.0] - 2026-11-28

### Added
- `RedisAdapter.Client() *redis.Client`.
- `DBAdapter.DB() *gorm.DB`.
- `RabbitMQAdapter.Connection() *amqp.Connection` dan `RabbitMQAdapter.Channel() (*amqp.Channel, error)`.
- `EventBus.Broker()` dan `EventBus.GetBroker(name string) (broker.Adapter, bool)`.
- `.gitignore`.

### Changed
- Interface `EventBus` mendapat method `Broker` dan `GetBroker`. Implementasi custom `EventBus` di luar library perlu menambahkan kedua method ini.

### Removed
- File `.DS_Store` dihapus dari repository.

## [1.3.0] - 2026-08-25

### Added
- RabbitMQ: auto-reconnect dengan exponential backoff untuk koneksi non-shared (config `reconnect_min_interval`, `reconnect_max_interval`).
- Redis: retry command dengan backoff (config `max_retries`, `min_retry_backoff`, `max_retry_backoff`) dan health-check ping untuk subscription (config `health_check_interval`).

### Fixed
- RabbitMQ: `Publish` menunggu reconnect lalu retry, tidak lagi gagal permanen saat channel/koneksi tertutup.
- RabbitMQ: consumer melanjutkan konsumsi setelah reconnect (queue/binding dideklarasikan ulang).
- Redis: goroutine leak pada `Subscribe` saat `ctx` dibatalkan.

## [1.2.0] - 2026-06-20

### Added
- Multi-broker routing lewat `Config.Brokers` dan `TopicConfig.Brokers`.
- Interface `Middleware` (`BeforeHandle` / `AfterHandle`) per topic.
- `RetryPolicy{MaxRetry, Delay}` per topic.
- Interface `FallbackAdapter` dan `Config.Fallback`.
- Broadcast worker pool asynchronous (`Config.BroadcastWorkerCount`, `Config.BroadcastQueueSize`).
- Type alias `Adapter = Broker`.

### Changed
- `RetryPolicy.Delay` sekarang benar-benar menunda antar attempt.

### Removed
- `runAfterPublish` (kode mati) dan field `FallbackConfig.MaxRetry`.

### Fixed
- Goroutine leak pada worker `LocalBus`.
- `LocalBus.Close()` menyelesaikan pesan yang masih di buffer sebelum return.
- `eventBus.Close()` menguras broadcast queue sebelum memutus koneksi broker.

## [1.1.0] - 2026-06-20

### Added
- Dukungan payload dari publisher eksternal.
- Shared connection lewat config `amqp_connection`, `redis_client`, dan `db_instance`.
- Layer EventBus dengan routing lokal dan broker per topic.
- Worker pool lokal (`WorkerPool`, `BufferSize`).

### Changed
- Dependency `streadway/amqp` diganti `rabbitmq/amqp091-go`.
- RabbitMQ memakai QoS prefetch lewat `pool_limit`.
- Format nama queue RabbitMQ menjadi `{worker_name}.{topic}`.

### Fixed
- `worker_name` RabbitMQ tidak diterapkan ke nama queue.

## [1.0.0] - 2026-03-24

### Added
- Interface `Broker` (`Connect`, `Disconnect`, `Publish`, `Subscribe`).
- Adapter RabbitMQ, Redis, dan Database (MySQL/PostgreSQL via GORM).
- Factory `broker.New` dan registry adapter.
- Struct `Message` dan helper `broker.NewMessage`.

[Unreleased]: https://github.com/budimanlai/go-message-broker/compare/v1.5.0...HEAD
[1.5.0]: https://github.com/budimanlai/go-message-broker/compare/v1.4.0...v1.5.0
[1.4.0]: https://github.com/budimanlai/go-message-broker/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/budimanlai/go-message-broker/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/budimanlai/go-message-broker/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/budimanlai/go-message-broker/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/budimanlai/go-message-broker/releases/tag/v1.0.0
