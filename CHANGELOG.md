# Changelog

Semua perubahan penting pada project ini dicatat di file ini.

Format mengikuti [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), dan project ini memakai [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Penjelasan lengkap dan contoh penggunaan setiap rilis ada di [RELEASE.md](RELEASE.md).

## [Unreleased]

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

[Unreleased]: https://github.com/budimanlai/go-message-broker/compare/v1.4.0...HEAD
[1.4.0]: https://github.com/budimanlai/go-message-broker/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/budimanlai/go-message-broker/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/budimanlai/go-message-broker/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/budimanlai/go-message-broker/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/budimanlai/go-message-broker/releases/tag/v1.0.0
