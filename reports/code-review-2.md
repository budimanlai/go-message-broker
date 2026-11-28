# Laporan Code Review #2 (Verifikasi Perbaikan) — go-message-broker

- **Tanggal:** 2026-11-28
- **Commit:** `be8a1e3` (`Fix findings from 2026-11-28 code review audit`)
- **Laporan sebelumnya:** `reports/code-review.md` (commit `0471b54`)

## Ringkasan
- Cakupan: Seluruh repository setelah commit perbaikan `be8a1e3` (`Fix findings from 2026-11-28 code review audit`) dan `20db68b` (`Add integration test guide, compose file, and runner script`), mencakup kode utama, unit test, dan integration test terhadap service sungguhan.
- Hasil otomatis: `go build ./...` / `go vet ./...` / `go vet -tags integration ./...` / `go test -race -count=1 ./...` → **lulus** (6 package termasuk `internal/safecall` lulus unit test dengan `-race`)
- Integration test: **PASS 98 / FAIL 0 / SKIP 0 / DATA RACE 0** (dijalankan melalui `scripts/integration-test.sh` terhadap container Docker RabbitMQ 3, Redis 7, MySQL 8, dan PostgreSQL 16 sungguhan). Kualitas integration test valid (bukan test bohongan), namun ada 3 catatan cakupan assertion pada test yang dicantumkan di bagian Saran.
- Status temuan sebelumnya: **10 dari 10 temuan sebelumnya (3 Kritis, 3 Tinggi, 3 Sedang, 1 Rendah) ditambah 3 saran telah diperbaiki dengan benar.**
- Temuan tersisa / baru: 0 Kritis, 0 Tinggi, 1 Sedang, 0 Rendah, 7 Saran

## Temuan

### [SEDANG] `RabbitMQAdapter.Disconnect()` tidak menghentikan consumer aktif pada mode shared connection jika `ctx` tidak dibatalkan, serta menutup koneksi sebelum handler yang sedang berjalan selesai melakukan ack pada mode non-shared
- Kategori: Bug
- Lokasi: `adapters/rabbitmq/rabbitmq_adapter.go:355-370`, `adapters/rabbitmq/rabbitmq_adapter.go:506-512`, `adapters/rabbitmq/rabbitmq_adapter.go:699-742`
- Bukti:
  ```go
  // adapters/rabbitmq/rabbitmq_adapter.go:355-370
  func (r *RabbitMQAdapter) Disconnect() error {
  	r.stopOnce.Do(func() { close(r.stopCh) })

  	r.mu.RLock()
  	ch := r.pubChannel
  	conn := r.conn
  	r.mu.RUnlock()

  	if ch != nil {
  		_ = ch.Close()
  	}
  	if !r.isShared && conn != nil {
  		return conn.Close()
  	}
  	return nil
  }
  ```
  ```go
  // adapters/rabbitmq/rabbitmq_adapter.go:716-741
  	// Runs before the channel is closed (defers are LIFO), so in-flight
  	// handlers can still ack their messages.
  	defer func() {
  		close(jobs)
  		wg.Wait()
  	}()

  	for {
  		select {
  		case <-ctx.Done():
  			log.Printf("[RabbitMQ] stop consumer: %s", queueName)
  			return

  		case d, ok := <-msgs:
  			if !ok {
  				return
  			}
  			select {
  			case jobs <- d:
  			case <-ctx.Done():
  				// Not acked: the broker requeues it when the channel closes.
  				log.Printf("[RabbitMQ] stop consumer: %s", queueName)
  				return
  			}
  		}
  	}
  ```
- Skenario:
  Berbeda dengan `DBAdapter` (`adapters/db/db_adapter.go:158-166`) dan `RedisAdapter` (`adapters/redis/redis_adapter.go:131-139`) yang pada commit `be8a1e3` sudah dilengkapi `subWg` dan pembatalan `ctx` consumer saat `<-stopCh`, `RabbitMQAdapter` belum menerapkan mekanisme yang sama di `runConsumer` dan `Disconnect()`:
  1. **Mode shared connection (`amqp_connection`, `r.isShared == true`):** Saat `r.Disconnect()` dipanggil, `r.stopCh` ditutup tetapi `r.conn` tidak ditutup (`if !r.isShared && conn != nil`), sehingga channel consumer `ch` dan `msgs` tetap terbuka. Karena loop `select` di `runConsumer` (baris 723-741) hanya memantau `<-ctx.Done()` dan `<-msgs` **tanpa memantau `<-r.stopCh`**, consumer yang dipanggil dengan `r.Subscribe(context.Background(), ...)` tidak pernah keluar dari `runConsumer` setelah `r.Disconnect()` → goroutine consumer beserta `r.concurrency` worker tetap hidup dan terus mengonsumsi pesan dari RabbitMQ.
  2. **Mode non-shared (`r.isShared == false`) atau saat `eb.Close()`:** Di `runConsumer` (baris 716-721), `defer wg.Wait()` sengaja diletakkan sebelum `defer ch.Close()` agar ketika `ctx` dibatalkan, handler yang sedang berjalan masih bisa memanggil `d.Ack(false)` (baris 760) atau `republish` di `handleFailure` (baris 757) sebelum channel ditutup. Namun karena `RabbitMQAdapter.Disconnect()` tidak menunggu consumer selesai (`subWg.Wait()`) sebelum memanggil `conn.Close()` (baris 367), pemanggilan `eb.Close()` (yang membatalkan `e.ctx` lalu langsung memanggil `b.Disconnect()` di `eventbus/eventbus.go:278-310`) atau pemanggilan `r.Disconnect()` akan langsung menutup koneksi TCP AMQP sementara handler yang sedang berjalan belum selesai → saat handler tersebut selesai beberapa milidetik kemudian, `d.Ack(false)` gagal karena channel/koneksi sudah ditutup oleh `Disconnect()`, sehingga pesan yang sudah selesai diproses di-requeue oleh RabbitMQ dan diproses ulang saat service hidup kembali.
- Perbaikan:
  1. Di `runConsumer` (baris 724 dan 735), tambahkan `case <-r.stopCh:` pada kedua `select` (atau turunkan `ctx` di `Subscribe` yang otomatis dibatalkan saat `<-r.stopCh`, sama seperti di `DBAdapter.Subscribe` dan `RedisAdapter.Subscribe`).
  2. Lacak goroutine `Subscribe` (`consumeLoop` dan `autoRetryFailover`) dengan `subWg sync.WaitGroup` (dan tolak `Subscribe` setelah `Disconnect()`), lalu panggil `r.subWg.Wait()` di `RabbitMQAdapter.Disconnect()` **sebelum** menutup `pubChannel` dan `conn.Close()`.
- Keyakinan: Pasti

---

## Saran (best practice, bukan bug)
- `adapters/db/db_adapter.go:379-386`: Kondisi `if claimErr != nil && ctx.Err() != nil` sebaiknya dilonggarkan menjadi `if ctx.Err() != nil` (dengan mengembalikan `ctx.Err()` bila `claimErr == nil`). Jika `ctx` dibatalkan tepat ketika klaim pesan terakhir di dalam loop selesai (`claimErr == nil`, tetapi `ctx.Err() != nil`), semua pesan yang baru diklaim akan dikembalikan ke `pending` melalui `releaseClaim` tanpa memanggil handler menggunakan `ctx` yang sudah dibatalkan.
- `eventbus/middleware.go:32`: Pertimbangkan memanggil `safecall.Handle(ctx, handler, msg)` di dalam `applyMiddleware` supaya jika topic memakai `Middleware` tanpa `RetryPolicy` (`cfg.Retry == nil`) dan handler panic, hook `AfterHandle(ctx, msg, handlerErr)` tetap menerima error hasil recovery panic tersebut sebelum diteruskan ke adapter.
- `eventbus/eventbus.go:201-213`, `eventbus/worker.go:39-41`: `Emit(ctx, topic, msg)` belum meneruskan `ctx` pemanggil ke `broadcast` / `publishToBroker` (untuk menghormati pembatalan/deadline `ctx` pemanggil saat antrian worker pool penuh atau saat publish synchronous).
- `broker.go:5-10`, `factory.go:8-35`, `handler.go:5`, `queue.go:5-8`: Tambahkan komentar godoc pada tipe dan fungsi publik di root package.
- `adapters/rabbitmq/rabbitmq_audit_integration_test.go:56-61`: Pada `TestIntegration_HandlerPanicGoesToFailover`, test langsung selesai begitu `queueLen(failover) == 1` tanpa memastikan antrian utama (`r.queueName(topic)`) sudah kosong (`queueLen == 0`). Di log eksekusi integration test terlihat `t.Cleanup` (`Disconnect()`) menutup koneksi saat `handleFailure` masih menunggu confirm dari `republish`, sehingga mencetak `move to failover queue ... failed, requeueing: Exception (504) Reason: "channel/connection is not open"` dan pesan asli tidak sempat di-Ack dari antrian utama. Tambahkan juga assertion `queueLen(t, r, r.queueName(topic)) == 0`.
- `adapters/db/db_integration_test.go:27-52` & `adapters/db/db_audit_integration_test.go:16-35`: DDL tabel `broker` pada test masih tidak menyertakan `UNIQUE KEY idx_broker_worker_topic (worker_name, topic)` agar `TestIntegration_DuplicateRegistrationsNoDuplicateMessages` bisa menyisipkan 2 baris duplikat secara manual. Akibatnya, jalur penanganan error unique constraint di `registerWorker` (`adapters/db/db_adapter.go:288-298`) saat dua instance memanggil `Subscribe` bersamaan pada skema baru belum ikut teruji di integration test. Tambahkan satu subtest khusus yang memasang unique index tersebut lalu memanggil `Subscribe` secara paralel.
- `eventbus/close_test.go:15-62`: Pada unit test `TestClose_EmitAfterCloseIsPublished`, mock `countingBroker.Publish` tetap mengembalikan `nil` meskipun `countingBroker.Disconnect` sudah dipanggil oleh `eb.Close()`. Pada broker sungguhan (mode non-shared), `eb.Close()` sudah memutus koneksi adapter sehingga `Emit` yang dipanggil *setelah* `eb.Close()` selesai akan gagal di `adapter.Publish` (dan masuk ke `FallbackAdapter.Store` bila dikonfigurasi, atau mengembalikan error). Sebaiknya tambahkan test dengan `FallbackAdapter` pada broker yang menolak `Publish` setelah `Disconnect()` agar sesuai perilaku adapter nyata.

## Yang sudah dicek dan aman
- **Perbaikan Temuan Kritis #1 (`eventbus/eventbus.go:69-73, 265-313, 380-400`, `eventbus/localbus.go:57-90`):** `Close()` kini menutup `LocalBus` terlebih dahulu (sehingga pipeline local → broker tetap terkirim), melindungi `e.broadcastQueue` dengan `queueMu` + `queueClosed` (sehingga tidak ada pesan yang masuk ke channel mati saat/setelah `Close()`), idempotent dengan `closeOnce`, serta menggabungkan semua error `Disconnect()` dengan `errors.Join`. `LocalBus.Emit` setelah `Close()` mengembalikan `errLocalBusClosed`.
- **Perbaikan Temuan Kritis #2 (`internal/safecall/safecall.go:18-26`, `rabbitmq_adapter.go:756`, `db_adapter.go:406`, `redis_adapter.go:228`, `eventbus/retry.go:42`):** Panic pada handler di seluruh adapter dan di loop retry EventBus kini di-recover oleh `safecall.Handle`, di-log beserta stack trace, dan diubah menjadi `error` biasa sehingga mengikuti alur retry/redelivery/failover normal tanpa mematikan proses.
- **Perbaikan Temuan Kritis #3 (`adapters/db/db_adapter.go:199-205, 276-300`, `adapters/db/models.go:6-7`):** Query fan-out `Publish` kini menggunakan subquery `SELECT DISTINCT b.worker_name, b.topic`, model dan dokumentasi tabel `broker` memakai `VARCHAR(255)` serta `uniqueIndex:idx_broker_worker_topic`, dan `registerWorker` menangani race `FirstOrCreate` ketika terjadi konflik unique index.
- **Perbaikan Temuan Tinggi #4 (`adapters/rabbitmq/rabbitmq_adapter.go:910, 939-974`):** `intHeader` kini membatasi nilai header `x-retry-count` dan `x-failover-retries` dari tipe integer apa pun (termasuk `uint64`) ke rentang `[0, math.MaxInt32 - 1]`, mencegah retry miliaran kali akibat angka negatif maupun overflow `int32`.
- **Perbaikan Temuan Tinggi #5 (`adapters/rabbitmq/rabbitmq_adapter.go:49, 377-379, 774-776, 821-824`):** `handleFailure` kini menggunakan context tersendiri dengan `republishTimeout` (`10s`) untuk `republish`, serta `Publish` dan `republish` memeriksa `ctx.Err()` sebelum memanggil `PublishWithDeferredConfirmWithContext`.
- **Perbaikan Temuan Tinggi #6 pada DB & Redis (`adapters/db/db_adapter.go:158-166, 217-273`, `adapters/redis/redis_adapter.go:131-139, 165-261`):** `DBAdapter.Disconnect()` dan `RedisAdapter.Disconnect()` kini menutup `stopCh`, membatalkan `ctx` turunan milik subscriber, menunggu seluruh goroutine subscriber dan in-flight handler selesai melalui `subWg.Wait()`, serta menolak `Subscribe` setelah `Disconnect()`.
- **Perbaikan Temuan Sedang #7 (`eventbus/eventbus.go:220`, `eventbus/retry.go:35, 62-66`):** `applyRetry` kini menerima `e.publishTimeout` (`Config.PublishTimeout`) dan menerapkannya pada `FallbackAdapter.Store`.
- **Perbaikan Temuan Sedang #8 (`adapters/db/db_adapter.go:360-386, 420, 425-434`):** Error di tengah loop klaim pada `DBAdapter.poll` kini menghentikan loop klaim (`break`) tanpa menelantarkan pesan yang sudah terlanjur diklaim: pesan tetap diproses, atau dikembalikan ke `pending` tanpa menambah `retry_count` lewat `releaseClaim` jika `ctx` sudah dibatalkan.
- **Perbaikan Temuan Sedang #9 (`adapters/rabbitmq/rabbitmq_adapter.go:419-424, 445-470, 568-572, 584-609`):** `consumeLoop` kini memakai `waitToResume` dengan exponential backoff saat hanya channel consumer yang tertutup sementara `conn` masih terbuka, dan `Publish` otomatis membuka ulang `pubChannel` lewat `reopenPubChannel` jika channel publish tertutup pada koneksi yang masih aktif.
- **Perbaikan Temuan Rendah #10 (`adapters/db/db_adapter.go:200-205`):** Kolom `created_at` pada `DBAdapter.Publish` kini diisi menggunakan `now()` (UTC) dari Go, konsisten dengan `processing_at`.
