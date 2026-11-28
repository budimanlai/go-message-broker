# Laporan Code Review — go-message-broker

- **Tanggal:** 2026-11-28
- **Commit:** `0471b54` (`audit` / `origin/development`)

## Ringkasan
- Cakupan: Seluruh kode, test, dan dokumentasi di repository (`broker.go`, `factory.go`, `handler.go`, `message.go`, `queue.go`, `adapters/rabbitmq`, `adapters/redis`, `adapters/db`, `eventbus`, `examples`, dan `docs/*.md` pada commit `0471b54`)
- Hasil otomatis: `go build ./...` / `go vet ./...` / `go vet -tags integration ./...` / `go test -race -count=1 ./...` → **lulus** (5 package lulus unit test dengan `-race`; integration test `-tags integration` tidak dijalankan karena env `GMB_*` tidak diset)
- Temuan: 3 Kritis, 3 Tinggi, 3 Sedang, 1 Rendah, 7 Saran

## Temuan

### [KRITIS] `EventBus` dalam mode worker pool kehilangan pesan secara diam-diam saat `Emit` dipanggil setelah atau selama `Close()`
- Kategori: Bug
- Lokasi: `eventbus/eventbus.go:252-268`, `eventbus/eventbus.go:351-366`
- Bukti:
  ```go
  func (e *eventBus) Close() error {
  	if e.cancel != nil {
  		e.cancel()
  	}

  	// Wait for broadcast workers to finish their current job, then drain
  	// any remaining items in the queue before disconnecting brokers.
  	e.broadcastWg.Wait()
  	for len(e.broadcastQueue) > 0 {
  		if err := e.publishSync(<-e.broadcastQueue); err != nil {
  			log.Printf("[EventBus] %v (message lost: configure Config.Fallback to keep it)", err)
  		}
  	}

  	if e.local != nil {
  		e.local.Close()
  	}
  ```
  ```go
  func (e *eventBus) publishToBroker(b broker.Adapter, name string, topic string, msg Message) error {
  	job := broadcastJob{adapter: b, name: name, topic: topic, msg: msg}

  	if e.broadcastQueue != nil {
  		select {
  		case e.broadcastQueue <- job:
  			return nil
  		case <-e.ctx.Done():
  			// Closed: the queue is no longer drained. Publish synchronously
  			// instead of dropping the message.
  			return e.publishSync(job)
  		}
  	}

  	return e.publishSync(job)
  }
  ```
- Skenario:
  1. **`Emit` dipanggil setelah `Close()` (atau setelah loop drain di baris 260 selesai):** Ketika `e.ctx` sudah dibatalkan (`e.cancel()`), `e.broadcastQueue` adalah buffered channel (kapasitas default 100) yang sudah kosong (`len == 0`). Di Go, jika beberapa `case` pada `select` sama-sama siap (`e.broadcastQueue <- job` siap karena buffer tidak penuh, dan `<-e.ctx.Done()` siap karena context sudah dibatalkan), runtime Go memilih salah satu secara **acak (50/50)** → ~50% pemanggilan `Emit` setelah `Close()` memilih `case e.broadcastQueue <- job:`, memasukkan pesan ke channel yang tidak akan pernah dibaca lagi oleh worker maupun drain loop, dan mengembalikan `nil` (seolah-olah sukses) tanpa memanggil `publishSync` ataupun `FallbackAdapter.Store`. Pesan hilang di memori tanpa error, bertentangan dengan `CHANGELOG.md:31`.
  2. **Pipeline `LocalBus` → `Emit` ke broker saat `Close()`:** Sesuai pipeline di `docs/eventbus.md:333-338`, handler lokal sering memanggil `eb.Emit(ctx, "telemetry.persistent", fwdMsg)`. Karena `Close()` menghentikan broadcast worker (`e.broadcastWg.Wait()`) dan menguras `e.broadcastQueue` (baris 259-264) **sebelum** memanggil `e.local.Close()` (baris 266-268), pesan yang di-`Emit` ke broker oleh handler lokal saat `e.local.Close()` menguras buffer lokal akan masuk ke `publishToBroker` setelah drain `broadcastQueue` selesai → ~50% pesan tersebut masuk ke `e.broadcastQueue` dan hilang permanen.
- Perbaikan:
  1. Di `Close()`, panggil `e.local.Close()` **sebelum** `e.cancel()`, `e.broadcastWg.Wait()`, dan loop drain `e.broadcastQueue`.
  2. Di `publishToBroker`, cek `if e.ctx.Err() != nil { return e.publishSync(job) }` **sebelum** `select` (atau lindungi penutupan queue dengan mutex/flag) agar `e.broadcastQueue <- job` tidak pernah dieksekusi setelah `e.ctx` dibatalkan.
- Keyakinan: Pasti

---

### [KRITIS] Panic pada handler subscriber di RabbitMQ, Database, dan Redis tidak di-recover — mematikan seluruh proses, meninggalkan pesan DB tertahan di `processing`, dan memicu crash-loop tanpa batas di RabbitMQ
- Kategori: Security
- Lokasi: `adapters/rabbitmq/rabbitmq_adapter.go:661-675`, `adapters/db/db_adapter.go:310-330`, `adapters/redis/redis_adapter.go:166-178`
- Bukti:
  ```go
  // adapters/rabbitmq/rabbitmq_adapter.go:661-675
  func (r *RabbitMQAdapter) handleDelivery(ctx context.Context, ch *amqp.Channel, d amqp.Delivery, queueName, topic string, handler broker.Handler) {
  	m := broker.Message{
  		ID:        d.MessageId,
  		Topic:     topic,
  		Payload:   d.Body,
  		Headers:   make(map[string]string),
  		Timestamp: d.Timestamp,
  	}

  	if err := handler(ctx, m); err != nil {
  		r.handleFailure(ctx, ch, d, queueName, err)
  		return
  	}
  	_ = d.Ack(false)
  }
  ```
  ```go
  // adapters/db/db_adapter.go:321-330
  			// Call the handler
  			if err := handler(ctx, brokerMsg); err != nil {
  				log.Printf("Handler failed for message ID %d: %v", msg.ID, err)
  				// Increment retry count
  				d.incrementRetry(context.Background(), msg.ID, err.Error())
  			} else {
  				// Success
  				d.updateStatus(context.Background(), msg.ID, statusDone, "")
  			}
  ```
- Skenario:
  Berbeda dengan `LocalBus` yang menangkap panic (`defer func() { recover() }()` di `eventbus/localbus.go:86,107`), worker goroutine pada `RabbitMQAdapter`, `DBAdapter`, dan `RedisAdapter` (serta `applyRetry`/`applyMiddleware` di `eventbus`) memanggil `handler` tanpa `recover()`. Jika payload dari publisher eksternal memicu panic di handler (misalnya nil pointer dereference atau indeks slice di luar batas):
  1. **Seluruh proses mati:** di Go, panic yang tidak di-recover di dalam goroutine pekerja langsung mematikan seluruh proses.
  2. **RabbitMQ melewati `max_redelivery` dan failover queue (infinite crash-loop):** karena proses mati sebelum `r.handleFailure` sempat menambah header `x-retry-count` atau memindahkan pesan ke failover queue, broker RabbitMQ mengembalikan pesan yang belum di-ack ke antrian utama **dengan `x-retry-count` tetap sama**. Saat proses hidup kembali, pesan yang sama langsung dikonsumsi lagi, memicu panic lagi, dan me-restart service tanpa henti (`max_redelivery` tidak pernah tercapai).
  3. **DB meninggalkan seluruh batch pesan tertahan di `processing`:** di `DBAdapter.poll` (baris 292-303), hingga `pool_limit` (default 10) pesan sudah di-update menjadi `status = 'processing'` sebelum goroutine handler dijalankan. Saat satu handler panic dan mematikan proses, baik pesan penyebab panic maupun pesan lain dalam batch tersebut tertahan di `status = 'processing'` sampai `processing_timeout` (default 5 menit) lewat.
- Perbaikan:
  Tambahkan `defer func()` dengan `recover()` saat memanggil `handler` di ketiga adapter (atau ubah panic menjadi `error`, misalnya `err = fmt.Errorf("handler panic: %v", r)`), sehingga kegagalan tetap melewati mekanisme `handleFailure` (RabbitMQ), `incrementRetry` (DB), log error (Redis), maupun `RetryPolicy`/`Fallback` (EventBus).
- Keyakinan: Pasti

---

### [KRITIS] Race condition pada `DBAdapter.registerWorker` tanpa unique constraint pada tabel `broker` menyebabkan pesan diproses ganda secara permanen
- Kategori: Bug
- Lokasi: `adapters/db/db_adapter.go:169-177`, `adapters/db/db_adapter.go:219-231`, `adapters/db/models.go:5-10`
- Bukti:
  ```go
  func (d *DBAdapter) registerWorker(ctx context.Context, topic string) error {
  	// Use FirstOrCreate to avoid duplicates
  	// Note: We assume d.workerName is set (defaults to "default-worker")
  	b := Broker{
  		WorkerName: d.workerName,
  		Topic:      topic,
  		Status:     "active",
  	}

  	return d.db.WithContext(ctx).
  		Where(Broker{WorkerName: d.workerName, Topic: topic}).
  		FirstOrCreate(&b).Error
  }
  ```
  ```go
  	query := `
  		INSERT INTO broker_messages (worker_name, topic, payload, status, created_at, retry_count)
  		SELECT b.worker_name, b.topic, ?, 'pending', now(), 0
  		FROM broker b
  		WHERE b.topic = ? AND b.status = 'active'
  	`

  	// Note: We use explicit column selection instead of * to be safe
  	result := d.db.WithContext(ctx).Exec(query, payload, topic)
  ```
- Skenario:
  Tabel `broker` (baik di `adapters/db/models.go:5-10`, `docs/adapter-db.md:27-33`, maupun `adapters/db/db_integration_test.go:29-32`) tidak memiliki `PRIMARY KEY` atau `UNIQUE` constraint pada `(worker_name, topic)`, dan `FirstOrCreate` di GORM tidak atomik (`SELECT ... LIMIT 1` diikuti `INSERT`).
  Saat dua instance service dengan `worker_name` yang sama (horizontal scaling yang dijanjikan aman di `docs/adapter-db.md:202`) start secara bersamaan dan memanggil `Subscribe` untuk topic baru (atau `Subscribe` dipanggil lebih dari sekali untuk topic yang sama):
  1. Kedua instance menjalankan `SELECT` di `FirstOrCreate` secara bersamaan dan sama-sama melihat 0 baris.
  2. Kedua instance menjalankan `INSERT` dan menyisipkan **dua baris identik** `(worker_name, topic, 'active')` ke tabel `broker`.
  3. Karena query fan-out di `Publish` memakai `SELECT b.worker_name, b.topic ... FROM broker b` **tanpa `DISTINCT`**, setiap pemanggilan `Publish` berikutnya akan menyisipkan **2 baris pesan identik** (dengan `id` berbeda) ke `broker_messages` untuk `worker_name` yang sama.
  4. Klaim atomik `WHERE id = ? AND status = 'pending'` mengklaim masing-masing `id` secara terpisah → **setiap pesan pada topic tersebut diproses dua kali secara permanen tanpa disadari**.
- Perbaikan:
  1. Tambahkan `DISTINCT` pada query `Publish`: `SELECT DISTINCT b.worker_name, b.topic, ?, 'pending', ... FROM broker b WHERE b.topic = ? AND b.status = 'active'`.
  2. Tambahkan `PRIMARY KEY (worker_name, topic)` atau `UNIQUE INDEX` pada tabel/model `Broker` dan gunakan `clause.OnConflict{DoNothing: true}` di `registerWorker`.
- Keyakinan: Pasti

---

### [TINGGI] Header `x-retry-count` dari publisher eksternal tidak divalidasi di RabbitMQ, memungkinkan retry hampir tanpa batas atau bypass redelivery
- Kategori: Security
- Lokasi: `adapters/rabbitmq/rabbitmq_adapter.go:688-724`, `adapters/rabbitmq/rabbitmq_adapter.go:843-868`
- Bukti:
  ```go
  func (r *RabbitMQAdapter) handleFailure(ctx context.Context, ch *amqp.Channel, d amqp.Delivery, queueName string, handlerErr error) {
  	retries := retryCount(d.Headers)
  	if retries >= r.maxRedelivery {
  ...
  	headers := copyHeaders(d.Headers)
  	headers[retryCountHeader] = int32(retries + 1)
  ```
  ```go
  func retryCount(h amqp.Table) int { return intHeader(h, retryCountHeader) }

  func intHeader(h amqp.Table, key string) int {
  	switch v := h[key].(type) {
  	case int:
  		return v
  	case int8:
  		return int(v)
  	case int16:
  		return int(v)
  	case int32:
  		return int(v)
  	case int64:
  		return int(v)
  ```
- Skenario:
  Publisher eksternal dapat mengirim pesan beserta header AMQP arbitrer ke exchange `eventbus`:
  1. **Nilai negatif (`x-retry-count < 0`):** Jika publisher eksternal mengirim pesan yang gagal diproses handler dengan header `x-retry-count: int32(-2147483648)` (atau `-1000000`), `retryCount(d.Headers)` mengembalikan angka negatif tersebut. Pemeriksaan `if retries >= r.maxRedelivery` bernilai `false`, lalu pesan di-republish ke antrian utama dengan `x-retry-count = retries + 1` → pesan rusak tersebut akan di-retry hingga **lebih dari 2 miliar kali** (resource exhaustion) sebelum mencapai `max_redelivery` dan dipindah ke failover queue.
  2. **Integer overflow `int64` / `int32`:** Jika header `x-failover-retries` bernilai `int32(2147483647)` (`math.MaxInt32`), perhitungan `int32(intHeader(d.Headers, failoverRetriesHeader) + 1)` di baris 817 mengalami overflow menjadi `-2147483648`. Demikian pula jika `x-retry-count` dikirim sebagai `int64` yang melampaui batas `int32` dan menghasilkan nilai negatif saat dikonversi ke `int32(retries + 1)`.
- Perbaikan:
  Di `intHeader` (baris 848), kembalikan `0` jika nilai yang dibaca `< 0`, dan batasi nilai maksimum ke `math.MaxInt32 - 1` sebelum penjumlahan dan konversi ke `int32`.
- Keyakinan: Pasti

---

### [TINGGI] `RabbitMQAdapter.handleFailure` meneruskan `ctx` subscriber yang sudah dibatalkan ke `republish`, menyebabkan pesan terduplikasi saat shutdown
- Kategori: Bug
- Lokasi: `adapters/rabbitmq/rabbitmq_adapter.go:670-672`, `adapters/rabbitmq/rabbitmq_adapter.go:688-744`
- Bukti:
  ```go
  		if err := republish(ctx, ch, failover, d, headers); err != nil {
  			log.Printf("[RabbitMQ] move to failover queue %s failed, requeueing: %v", failover, err)
  			_ = d.Nack(false, true)
  			return
  		}
  		log.Printf("[RabbitMQ] message %q moved to failover queue %s after %d redeliveries: %v", d.MessageId, failover, retries, handlerErr)
  		_ = d.Ack(false)
  		return
  	}

  	log.Printf("[RabbitMQ] handler error on %s (redelivery %d/%d): %v", queueName, retries+1, r.maxRedelivery, handlerErr)

  	headers := copyHeaders(d.Headers)
  	headers[retryCountHeader] = int32(retries + 1)
  	if err := republish(ctx, ch, queueName, d, headers); err != nil {
  		// Could not republish: fall back to a plain requeue so the message
  		// is not lost (it keeps its current retry count).
  		log.Printf("[RabbitMQ] republish for retry failed, requeueing: %v", err)
  		_ = d.Nack(false, true)
  		return
  	}
  	_ = d.Ack(false)
  ```
  ```go
  func republish(ctx context.Context, ch *amqp.Channel, queue string, d amqp.Delivery, headers amqp.Table) error {
  	conf, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, false, false, amqp.Publishing{
  ...
  	})
  	if err != nil {
  		return err
  	}
  	return waitConfirm(ctx, ch, conf)
  }
  ```
- Skenario:
  Pada library `github.com/rabbitmq/amqp091-go v1.10.0` (`channel.go:1589-1591`), method `PublishWithDeferredConfirmWithContext` **mengabaikan parameter `ctx`** (langsung memanggil `PublishWithDeferredConfirm` dan mengirim frame `basic.publish` ke broker), sedangkan `conf.WaitContext(ctx)` (`confirms.go:231-238`) memilih `case <-ctx.Done(): return false, ctx.Err()`.
  Ketika `ctx` subscriber dibatalkan (misalnya saat `eb.Close()` / shutdown) sementara ada handler yang sedang berjalan:
  1. `runConsumer` menunggu handler selesai (`wg.Wait()` di baris 637) sebelum menutup channel `ch`.
  2. Handler mengembalikan error (misalnya karena operasi di dalam handler gagal akibat `ctx` dibatalkan, atau delay retry EventBus berhenti saat `ctx.Done()` tanpa fallback).
  3. `handleDelivery` memanggil `r.handleFailure(ctx, ch, d, queueName, err)` dengan `ctx` yang **sudah dibatalkan**.
  4. `republish(ctx, ...)` memanggil `ch.PublishWithDeferredConfirmWithContext(ctx, ...)` yang **tetap mengirim salinan pesan** ke failover queue (atau ke antrian utama dengan `x-retry-count + 1`).
  5. `waitConfirm(ctx, ch, conf)` memanggil `conf.WaitContext(ctx)` yang langsung mengembalikan `context.Canceled`.
  6. `handleFailure` mengira pengiriman salinan gagal, lalu memanggil `_ = d.Nack(false, true)` untuk me-requeue pesan asli → **pesan terduplikasi menjadi dua salinan aktif di RabbitMQ** (satu salinan hasil `republish` di `.failed` atau antrian utama, ditambah satu pesan asli yang di-requeue dengan `x-retry-count` lama).
  *(Hal yang sama juga berlaku pada `RabbitMQAdapter.Publish` di baris 374-394 jika dipanggil dengan `ctx` yang sudah kadaluarsa/dibatalkan: pesan tetap terkirim ke broker tetapi `Publish` mengembalikan `ctx.Err()`).*
- Perbaikan:
  1. Di `handleFailure`, buat context baru berbasis `context.Background()` dengan timeout (misalnya `repubCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second); defer cancel()`) untuk pemanggilan `republish`, serupa dengan `eventbus/retry.go:57` dan `adapters/db/db_adapter.go:325`.
  2. Di awal `RabbitMQAdapter.Publish` dan `republish`, tambahkan pengecekan `if err := ctx.Err(); err != nil { return err }` sebelum memanggil `ch.PublishWithDeferredConfirmWithContext`.
- Keyakinan: Pasti

---

### [TINGGI] Kebocoran goroutine pada `DBAdapter.Subscribe` dan `RedisAdapter.Subscribe` saat `Disconnect()` dipanggil tanpa membatalkan `ctx`
- Kategori: Bug
- Lokasi: `adapters/db/db_adapter.go:145-157`, `adapters/db/db_adapter.go:199-215`, `adapters/redis/redis_adapter.go:115-123`, `adapters/redis/redis_adapter.go:157-205`
- Bukti:
  ```go
  // adapters/db/db_adapter.go:145-157
  func (d *DBAdapter) Disconnect() error {
  	if d.isShared {
  		return nil
  	}
  	if d.db != nil {
  		sqlDB, err := d.db.DB()
  		if err != nil {
  			return err
  		}
  		return sqlDB.Close()
  	}
  	return nil
  }
  ```
  ```go
  // adapters/db/db_adapter.go:199-215
  	go func() {
  		// Use configured poll interval
  		ticker := time.NewTicker(d.pollInterval)
  		defer ticker.Stop()

  		for {
  			select {
  			case <-ctx.Done():
  				return
  			case <-ticker.C:
  				if err := d.poll(ctx, topic, handler); err != nil {
  					log.Printf("DB poll error: %v", err)
  				}
  			}
  		}
  	}()
  ```
- Skenario:
  Contoh penggunaan di dokumentasi (`docs/adapter-db.md:126-134` dan `docs/adapter-redis.md:65-73`) memanggil `b.Subscribe(context.Background(), ...)` dan mengandalkan `b.Disconnect()` untuk menghentikan adapter.
  - Berbeda dengan `RabbitMQAdapter` yang menutup `r.stopCh` pada `Disconnect()`, `DBAdapter.Disconnect()` tidak memberi sinyal berhenti ke goroutine `Subscribe`:
    - Pada mode non-shared: `sqlDB.Close()` menutup koneksi DB, tetapi goroutine polling beserta `time.Ticker` tetap berjalan selamanya dan mencetak `DB poll error: sql: database is closed` setiap `poll_interval`.
    - Pada mode shared (`db_instance`): koneksi DB tidak ditutup, sehingga goroutine subscriber **tetap aktif melakukan polling dan memproses pesan dari database** walaupun `Disconnect()` sudah dipanggil.
  - Pada `RedisAdapter.Subscribe`, `r.client.Subscribe` membuat objek `*redis.PubSub` dengan koneksi TCP tersendiri yang baru ditutup saat goroutine subscriber keluar (`defer pubsub.Close()`). Memanggil `r.Disconnect()` tanpa membatalkan `ctx` (baik pada mode shared client maupun non-shared client) membiarkan `r.concurrency + 1` goroutine beserta koneksi `PubSub` tetap hidup selamanya.
- Perbaikan:
  Tambahkan `stopCh chan struct{}` dan `stopOnce sync.Once` pada `DBAdapter` dan `RedisAdapter`, tutup `stopCh` di `Disconnect()`, dan tambahkan `case <-d.stopCh: return` / `case <-r.stopCh: return` pada loop `select` di `Subscribe`.
- Keyakinan: Pasti

---

### [SEDANG] `EventBus` mengabaikan `Config.PublishTimeout` saat memanggil `FallbackAdapter.Store` setelah retry subscriber habis
- Kategori: Bug
- Lokasi: `eventbus/eventbus.go:211`, `eventbus/retry.go:30`, `eventbus/retry.go:57`
- Bukti:
  ```go
  // eventbus/eventbus.go:211
  	withRetry := applyRetry(handler, cfg.Retry, e.fallback, topic)
  ```
  ```go
  // eventbus/retry.go:55-60
  		// Background context: ctx may already be cancelled (shutdown), and
  		// the message must still be stored.
  		storeCtx, cancel := context.WithTimeout(context.Background(), defaultPublishTimeout)
  		defer cancel()
  		if err := fallback.Adapter.Store(storeCtx, FailedPublish{
  ```
- Skenario:
  Pengguna mengonfigurasi `Config.PublishTimeout` (misalnya `30 * time.Second`) karena penyimpanan fallback membutuhkan waktu lebih dari 5 detik. Di jalur `Emit` (`eventbus/worker.go:40-45`), `e.publishTimeout` dipakai untuk `Publish` dan `FallbackAdapter.Store`. Namun di jalur subscriber (`applyRetry`), timeout untuk `fallback.Adapter.Store` masih di-hardcode ke konstanta `defaultPublishTimeout` (`5s`) → penyimpanan ke fallback saat retry subscriber habis tetap gagal timeout setelah 5 detik meskipun `Config.PublishTimeout` sudah dinaikkan.
- Perbaikan:
  Teruskan `e.publishTimeout` ke `applyRetry(handler, cfg.Retry, e.fallback, topic, e.publishTimeout)` dan gunakan nilai tersebut pada `context.WithTimeout` di `eventbus/retry.go:57`.
- Keyakinan: Pasti

---

### [SEDANG] Error di tengah loop klaim pesan pada `DBAdapter.poll` menelantarkan pesan yang sudah terlanjur diklaim (`status = 'processing'`) dan memotong jatah retry-nya
- Kategori: Bug
- Lokasi: `adapters/db/db_adapter.go:291-304`
- Bukti:
  ```go
  	claimed := messages[:0]
  	for _, m := range messages {
  		res := d.db.WithContext(ctx).Model(&BrokerMessage{}).
  			Where("id = ? AND status = ?", m.ID, statusPending).
  			Updates(map[string]interface{}{"status": statusProcessing, "processing_at": now()})
  		if res.Error != nil {
  			return res.Error
  		}
  		if res.RowsAffected == 1 {
  			claimed = append(claimed, m)
  		}
  	}
  	messages = claimed
  ```
- Skenario:
  `poll()` mengambil hingga `pool_limit` (default 10) pesan `pending`, lalu mengklaimnya satu per satu dengan `UPDATE ... SET status = 'processing'`. Jika pesan ke-1 dan ke-2 berhasil diklaim (`RowsAffected == 1`), tetapi klaim pesan ke-3 gagal (`res.Error != nil`, misalnya karena `ctx` dibatalkan saat shutdown atau gangguan koneksi DB sesaat), `poll()` langsung mengeksekusi `return res.Error` tanpa menjalankan handler untuk pesan ke-1 dan ke-2 yang sudah ada di `claimed` → pesan ke-1 dan ke-2 tertahan di `status = 'processing'` selama `processing_timeout` (default 5 menit), lalu saat `recoverStale` berjalan, `retry_count` keduanya ditambah 1 dengan `error_message = 'processing timeout'` padahal handler belum pernah dijalankan sama sekali (bahkan jika `max_retry: 0`, pesan langsung berstatus `failed` tanpa pernah diproses satu kali pun).
- Perbaikan:
  Saat `res.Error != nil` terjadi di dalam loop klaim, log error tersebut dan hentikan loop klaim (`break`), lalu tetap lanjutkan pemrosesan untuk pesan-pesan yang sudah berhasil masuk ke slice `claimed` (atau kembalikan statusnya ke `pending` tanpa menambah `retry_count`).
- Keyakinan: Pasti

---

### [SEDANG] `RabbitMQAdapter.consumeLoop` dan `Publish` dapat menggantung selamanya jika channel AMQP tertutup sementara koneksi TCP (`*amqp.Connection`) masih terbuka
- Kategori: Bug
- Lokasi: `adapters/rabbitmq/rabbitmq_adapter.go:258-283`, `adapters/rabbitmq/rabbitmq_adapter.go:396-410`, `adapters/rabbitmq/rabbitmq_adapter.go:505-525`
- Bukti:
  ```go
  		ch, msgs, queueName, consumerTag, err := r.setupConsumer(conn, topic)
  		if err != nil {
  			log.Printf("[RabbitMQ] setup consumer for topic %q failed: %v", topic, err)
  			if !r.waitForReconnectOrDone(ctx, reconnected) {
  				return
  			}
  			continue
  		}

  		log.Printf("[RabbitMQ] consumer started: %s", queueName)
  		r.runConsumer(ctx, ch, msgs, consumerTag, queueName, topic, handler)

  		if ctx.Err() != nil {
  			return
  		}

  		log.Printf("[RabbitMQ] consumer %s lost connection — waiting to resume", queueName)
  		if !r.waitForReconnectOrDone(ctx, reconnected) {
  			return
  		}
  ```
- Skenario:
  Dalam protokol AMQP 0-9-1, error di level channel (seperti `PRECONDITION_FAILED` saat `QueueDeclare`, pembatalan consumer dari RabbitMQ Management UI, atau channel exception lainnya) hanya menutup `*amqp.Channel`, sedangkan `*amqp.Connection` tetap terbuka. Karena `superviseConnection` (baris 268) hanya memantau `conn.NotifyClose`, penutupan channel saja tidak memicu `reconnectLoop()` dan tidak pernah menutup `r.reconnectedCh`:
  1. Di `consumeLoop` (baris 508 dan 522): ketika `setupConsumer` gagal atau `runConsumer` keluar karena channel consumer tertutup sementara `conn` masih terbuka, `waitForReconnectOrDone(ctx, reconnected)` memblokir di `<-reconnected` **selamanya** → consumer untuk topic tersebut berhenti permanen walaupun koneksi ke broker masih hidup.
  2. Di `Publish` (baris 398-409): jika `r.pubChannel` tertutup akibat channel error sementara `r.conn` masih terbuka, `Publish` menerima `amqp.ErrClosed` (`isRecoverable(err) == true`) dan menunggu `<-reconnected` hingga `ctx` timeout, dan semua `Publish` berikutnya ikut gagal karena `r.pubChannel` tidak pernah dibuka ulang.
- Perbaikan:
  - Di `consumeLoop`, jika `conn != nil && !conn.IsClosed()`, tunggu dengan jeda backoff (`time.After(r.reconnectMinInterval)`) sebelum mencoba `setupConsumer` lagi alih-alih menunggu `<-reconnected`.
  - Pantau penutupan `pubChannel` (atau buka ulang `pubChannel` saat `ch.IsClosed() && !conn.IsClosed()`).
- Keyakinan: Pasti

---

### [RENDAH] Ketidakkonsistenan zona waktu antara `created_at` (SQL `now()`) dan `processing_at` (Go `time.Now().UTC()`) pada `DBAdapter`
- Kategori: Bug
- Lokasi: `adapters/db/db_adapter.go:169-177`, `adapters/db/db_adapter.go:233-236`
- Bukti:
  ```go
  	query := `
  		INSERT INTO broker_messages (worker_name, topic, payload, status, created_at, retry_count)
  		SELECT b.worker_name, b.topic, ?, 'pending', now(), 0
  		FROM broker b
  		WHERE b.topic = ? AND b.status = 'active'
  	`

  	// Note: We use explicit column selection instead of * to be safe
  	result := d.db.WithContext(ctx).Exec(query, payload, topic)
  ```
  ```go
  // now returns the current time in UTC. All timestamps the adapter writes and
  // compares (processing_at) go through here so they are consistent regardless
  // of the database/driver time zone settings.
  func now() time.Time { return time.Now().UTC() }
  ```
- Skenario:
  Fungsi `now()` di Go dibuat supaya semua timestamp yang ditulis adapter memakai UTC secara konsisten. Namun `Publish` (baris 171) masih memakai fungsi SQL `now()` (yang mengikuti zona waktu session database) untuk mengisi `created_at`, sedangkan `processing_at` diisi dengan `now()` dari Go (UTC). Jika database memakai timezone lokal (misalnya `Asia/Jakarta` UTC+7) pada kolom `DATETIME` / `TIMESTAMP` tanpa timezone, `created_at` tercatat dalam UTC+7 sementara `processing_at` tercatat dalam UTC (tampak 7 jam lebih awal daripada `created_at`).
- Perbaikan:
  Ganti `now()` di SQL `Publish` dengan parameter `?` dan oper nilai `now()` dari Go: `d.db.WithContext(ctx).Exec(query, payload, now(), topic)`.
- Keyakinan: Pasti

---

## Saran (best practice, bukan bug)
- `eventbus/eventbus.go:192-204`, `eventbus/worker.go:39-41`: `Emit(ctx, topic, msg)` tidak meneruskan `ctx` pemanggil ke `broadcast` / `publishToBroker`. Pada mode synchronous, `publishSync` sebaiknya membuat `context.WithTimeout(ctx, e.publishTimeout)` dari `ctx` pemanggil (bukan `context.Background()`), dan pada mode worker pool, `select` saat antrian penuh (`eventbus/eventbus.go:355-362`) sebaiknya ikut memilih `case <-ctx.Done(): return ctx.Err()` agar pemanggil tidak terblokir saat `ctx`-nya sudah dibatalkan.
- `eventbus/localbus.go:55-70`: `LocalBus.Emit` tidak memeriksa `b.ctx.Done()` maupun `ctx.Done()`, sehingga pemanggilan `LocalBus.Emit` setelah `LocalBus.Close()` tetap memasukkan pesan ke channel yang worker-nya sudah berhenti.
- `eventbus/eventbus.go:270-284`: `Close()` membuang error dari `b.Disconnect()` pada semua named broker di `e.brokers` (`_ = b.Disconnect()`) dan hanya mengembalikan error dari `e.broker.Disconnect()`. Sebaiknya gabungkan semua error dengan `errors.Join` dan lindungi `Close()` dengan `sync.Once` / mutex agar pemanggilan `Close()` berulang tidak memanggil `Disconnect()` dua kali pada adapter.
- `adapters/db/models.go:6`, `docs/adapter-db.md:28`: Kolom `broker.worker_name` didefinisikan sebagai `VARCHAR(25)`, sedangkan `broker_messages.worker_name` adalah `VARCHAR(255)`. Samakan menjadi `VARCHAR(255)` agar `worker_name` yang panjangnya > 25 karakter tidak gagal saat `Subscribe`.
- `adapters/rabbitmq/rabbitmq_adapter.go:662-668`: `docs/adapter-rabbitmq.md:193` menyarankan pengguna memantau header `x-failover-retries` untuk menangani pesan rusak yang terus berputar, tetapi `handleDelivery` selalu membuat `m.Headers = make(map[string]string)` kosong. Pertimbangkan menyalin header integer/string penting (`x-retry-count`, `x-failover-retries`) ke `m.Headers` (atau dokumentasikan di `adapter-rabbitmq.md` bahwa header tersebut hanya terlihat di AMQP / RabbitMQ Management UI, sesuai `docs/interop.md:130`).
- `eventbus/retry.go:59-64`: Saat `fallback.Adapter.Store` dipanggil karena retry subscriber habis, field `FailedPublish.Broker` tidak diisi (`""`). Dokumentasikan perilaku ini di `docs/eventbus.md:209` atau teruskan nama sumber broker saat membungkus handler per broker di `subscribeBrokers`.
- `broker.go:5-10`, `factory.go:8-35`, `handler.go:5`, `queue.go:5-8`: Tambahkan komentar godoc pada tipe dan fungsi publik (`Broker`, `AdapterFactory`, `Register`, `New`, `Handler`, `Queue`).

## Yang sudah dicek dan aman
- `factory.go:10-35`: `Register` dan `New` sudah dilindungi `sync.RWMutex`, menolak factory `nil` maupun registrasi nama adapter ganda dengan `panic`.
- `message.go:20-39` & `message_test.go:10-58`: `NewMessage` menghasilkan ID UUID v7 yang unik dan terurut berdasarkan waktu pembuatan meskipun dipanggil bersamaan dari banyak goroutine.
- `adapters/rabbitmq/rabbitmq_adapter.go:203-254`, `346-361`: `dialAndSetup` memeriksa `r.stopCh` di bawah lock `r.mu.Lock()` sebelum mengganti `r.conn`, sehingga koneksi hasil reconnect yang selesai bersamaan dengan `Disconnect()` langsung ditutup dan tidak bocor; channel publish dan consumer selalu mengaktifkan `ch.Confirm(false)`.
- `adapters/rabbitmq/rabbitmq_adapter.go:374-394`, `417-432`: `Publish` mengirim pesan dengan `DeliveryMode: amqp.Persistent`, menunggu publisher confirm broker, dan memperlakukan confirm nack karena channel tertutup (`ch.IsClosed()`) sebagai `amqp.ErrClosed` (recoverable) sehingga diulang setelah reconnect.
- `adapters/rabbitmq/rabbitmq_adapter.go:616-659`, `688-744`: Urutan `defer` (LIFO) di `runConsumer` memastikan worker pool selesai (`wg.Wait()`) sebelum `ch.Cancel` dan `ch.Close()` dipanggil; `concurrency: 1` memproses pesan berurutan; salinan pesan ke queue utama/failover menunggu publisher confirm (`republish`) sebelum pesan asli di-`Ack`; `drop_on_max_redelivery: true` melakukan `Nack(false, false)` tanpa membuat failover queue.
- `adapters/rabbitmq/rabbitmq_adapter.go:769-831`: `retryFailed` membatasi loop sebesar `q.Messages` di awal pemanggilan, memeriksa umur pesan berdasarkan `x-failed-at` (`minAge`), menghapus header kegagalan lama, menaikkan `x-failover-retries`, dan hanya meng-`Ack` pesan di failover queue setelah `republish` terkonfirmasi.
- `adapters/rabbitmq/rabbitmq_adapter.go:328-361`, `adapters/redis/redis_adapter.go:111-123`, `adapters/db/db_adapter.go:141-157`: Mode shared connection (`amqp_connection`, `redis_client`, `db_instance`) tidak menutup koneksi milik pemanggil saat `Disconnect()`, dan getter `Connection()`/`Channel()`/`Client()`/`DB()` bekerja sesuai dokumentasi.
- `adapters/redis/redis_adapter.go:129-207`: `Publish` dan `Subscribe` sebelum `Connect()` mengembalikan `errNotConnected` (tidak panic); saat `ctx` dibatalkan, subscriber menunggu worker yang sedang berjalan (`wg.Wait()`) sebelum menutup `pubsub.Close()`.
- `adapters/db/db_adapter.go:161-361`: Semua query SQL memakai parameter binding `?` (bebas dari SQL injection); klaim pesan memakai `UPDATE ... WHERE id = ? AND status = 'pending'` dan memeriksa `RowsAffected == 1`; urutan `SET` pada `failOrRetrySQL` (`status = CASE ...` sebelum `retry_count = retry_count + 1`) kompatibel baik untuk MySQL maupun PostgreSQL dengan total percobaan `max_retry + 1`; error pada `updateStatus` dan `incrementRetry` di-log.
- `eventbus/eventbus.go:155-250`, `eventbus/middleware.go:21-39`, `eventbus/retry.go:30-70`: `Emit` dan `Subscribe` sama-sama menghormati `TopicConfig.Brokers` dengan fallback ke `Config.Broker`; `Start` melakukan deduplikasi koneksi broker; urutan eksekusi `BeforeHandle → retry(handler) → AfterHandle` sesuai dokumentasi; jeda `RetryPolicy.Delay` berhenti saat `ctx` dibatalkan; `applyRetry` meneruskan error ke adapter broker jika tidak ada fallback atau `FallbackAdapter.Store` gagal sehingga pesan tidak di-ACK.
- Keamanan kredensial & transport: Tidak ada log atau pesan error di adapter yang membocorkan URL AMQP, password Redis, maupun DSN database, dan tidak ada kode yang menghalangi penggunaan TLS (`amqps://`, DSN dengan TLS, atau shared `*redis.Client` dengan `TLSConfig`).
