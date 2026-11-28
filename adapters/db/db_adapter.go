package db

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	broker "github.com/budimanlai/go-message-broker"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// DBAdapter implements a simple message queue using a SQL database table via GORM.
type DBAdapter struct {
	db           *gorm.DB
	driver       string
	dsn          string
	workerName   string
	isShared     bool
	pollInterval time.Duration
	poolLimit    int
	maxRetry     int

	// processingTimeout is how long a message may stay in "processing"
	// before it is considered abandoned (e.g. the worker crashed) and is
	// put back to "pending" (or "failed" once retries are exhausted).
	processingTimeout time.Duration
}

const (
	statusPending    = "pending"
	statusProcessing = "processing"
	statusDone       = "done"
	statusFailed     = "failed"

	defaultProcessingTimeout = 5 * time.Minute
)

// Ensure DBAdapter implements broker.Broker
var _ broker.Broker = (*DBAdapter)(nil)

func NewDBAdapter(config map[string]interface{}) (broker.Broker, error) {
	workerName, _ := config["worker_name"].(string)
	if workerName == "" {
		workerName = "default-worker"
	}

	// Default poll interval 2 seconds
	pollInterval := 2 * time.Second
	if interval, ok := config["poll_interval"].(time.Duration); ok {
		pollInterval = interval
	} else if intervalMs, ok := config["poll_interval_ms"].(int); ok {
		pollInterval = time.Duration(intervalMs) * time.Millisecond
	}

	// Default pool limit to 10
	poolLimit := 10
	if limit, ok := config["pool_limit"].(int); ok && limit > 0 {
		poolLimit = limit
	}

	// max_retry is the number of retries after the first failed attempt,
	// so a message is attempted at most max_retry+1 times before it is
	// marked "failed". Default 3.
	maxRetry := 3
	if retry, ok := config["max_retry"].(int); ok && retry >= 0 {
		maxRetry = retry
	}

	processingTimeout := defaultProcessingTimeout
	if v, ok := config["processing_timeout"].(time.Duration); ok && v > 0 {
		processingTimeout = v
	}

	adapter := &DBAdapter{
		workerName:        workerName,
		pollInterval:      pollInterval,
		poolLimit:         poolLimit,
		maxRetry:          maxRetry,
		processingTimeout: processingTimeout,
	}

	if dbInstance, ok := config["db_instance"].(*gorm.DB); ok {
		adapter.db = dbInstance
		adapter.isShared = true
		return adapter, nil
	}

	driver, _ := config["driver"].(string)
	dsn, _ := config["dsn"].(string)

	if driver == "" || dsn == "" {
		return nil, fmt.Errorf("db driver and dsn required")
	}

	adapter.driver = driver
	adapter.dsn = dsn

	return adapter, nil
}

func (d *DBAdapter) Connect() error {
	if d.isShared && d.db != nil {
		return nil
	}

	var dialector gorm.Dialector

	switch d.driver {
	case "mysql":
		dialector = mysql.Open(d.dsn)
	case "postgres":
		dialector = postgres.Open(d.dsn)
	default:
		return fmt.Errorf("unsupported driver: %s", d.driver)
	}

	var err error
	d.db, err = gorm.Open(dialector, &gorm.Config{})
	if err != nil {
		return err
	}

	// Schema migration should be handled externally
	return nil
}

// DB returns the underlying *gorm.DB so the application can reuse the same
// database connection pool for its own queries.
//
// For a non-shared adapter the connection is opened in Connect, so DB returns
// nil before Connect has been called. For a shared adapter it returns the
// instance passed via the "db_instance" config key.
//
// The connection is owned by the adapter (unless shared): do not close it;
// use Disconnect instead. *gorm.DB is safe for concurrent use and can be kept.
func (d *DBAdapter) DB() *gorm.DB {
	return d.db
}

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

var errNotConnected = errors.New("db: adapter not connected, call Connect first")

func (d *DBAdapter) Publish(ctx context.Context, topic string, msg broker.Message) error {
	if d.db == nil {
		return errNotConnected
	}
	payload := string(msg.Payload)

	// Optimized fan-out using single SQL query.
	// We use table alias 'b' to avoid any ambiguity.
	query := `
		INSERT INTO broker_messages (worker_name, topic, payload, status, created_at, retry_count)
		SELECT b.worker_name, b.topic, ?, 'pending', now(), 0
		FROM broker b
		WHERE b.topic = ? AND b.status = 'active'
	`

	// Note: We use explicit column selection instead of * to be safe
	result := d.db.WithContext(ctx).Exec(query, payload, topic)
	if result.Error != nil {
		return result.Error
	}

	if result.RowsAffected == 0 {
		log.Printf("Warning: Publish to topic '%s' resulted in 0 messages (no active workers found)", topic)
	}

	return nil
}

func (d *DBAdapter) Subscribe(ctx context.Context, topic string, handler broker.Handler) error {
	if d.db == nil {
		return errNotConnected
	}
	// Auto-register this worker for the topic if not exists
	err := d.registerWorker(ctx, topic)
	if err != nil {
		return fmt.Errorf("failed to register worker: %w", err)
	}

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
	return nil
}

// registerWorker ensures the current worker is in the broker table for fan-out.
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

// now returns the current time in UTC. All timestamps the adapter writes and
// compares (processing_at) go through here so they are consistent regardless
// of the database/driver time zone settings.
func now() time.Time { return time.Now().UTC() }

// failOrRetrySQL sets status to failed once the retry budget is exhausted,
// otherwise back to pending. It must be the first SET assignment: MySQL
// evaluates assignments left to right (later ones see updated values) while
// PostgreSQL always uses the old row, so keeping it before
// "retry_count = retry_count + 1" makes both read the old retry_count.
const failOrRetrySQL = "status = CASE WHEN retry_count + 1 > ? THEN '" + statusFailed + "' ELSE '" + statusPending + "' END"

// recoverStale returns messages stuck in "processing" longer than
// processingTimeout (their worker most likely crashed) to "pending", or marks
// them "failed" when they have no retries left. The timeout counts as a
// failed attempt so a message that crashes the worker every time cannot loop
// forever.
func (d *DBAdapter) recoverStale(ctx context.Context, topic string) error {
	res := d.db.WithContext(ctx).Exec(
		"UPDATE broker_messages SET "+failOrRetrySQL+", retry_count = retry_count + 1, error_message = ? "+
			"WHERE topic = ? AND worker_name = ? AND status = ? AND processing_at < ?",
		d.maxRetry, "processing timeout", topic, d.workerName, statusProcessing, now().Add(-d.processingTimeout),
	)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected > 0 {
		log.Printf("DB: recovered %d message(s) stuck in processing for topic '%s'", res.RowsAffected, topic)
	}
	return nil
}

func (d *DBAdapter) poll(ctx context.Context, topic string, handler broker.Handler) error {
	if err := d.recoverStale(ctx, topic); err != nil {
		return err
	}

	// 1. Fetch pending messages FOR THIS WORKER
	var messages []BrokerMessage

	result := d.db.WithContext(ctx).
		Where("topic = ? AND worker_name = ? AND status = ? AND retry_count <= ?", topic, d.workerName, statusPending, d.maxRetry).
		Order("id").
		Limit(d.poolLimit).
		Find(&messages)

	if result.Error != nil {
		return result.Error
	}

	if len(messages) == 0 {
		return nil
	}

	// 2. Claim each message atomically (pending -> processing). When several
	// instances run with the same worker_name they may SELECT the same rows;
	// the conditional UPDATE guarantees only one of them wins each row, so a
	// message is never processed twice.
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

	// 3. Process messages
	var wg sync.WaitGroup

	for _, m := range messages {
		wg.Add(1)
		go func(msg BrokerMessage) {
			defer wg.Done()

			brokerMsg := broker.Message{
				Topic:   topic,
				Headers: make(map[string]string),
			}
			if msg.Payload != nil {
				brokerMsg.Payload = []byte(*msg.Payload)
			}

			// Call the handler
			if err := handler(ctx, brokerMsg); err != nil {
				log.Printf("Handler failed for message ID %d: %v", msg.ID, err)
				// Increment retry count
				d.incrementRetry(context.Background(), msg.ID, err.Error())
			} else {
				// Success
				d.updateStatus(context.Background(), msg.ID, statusDone, "")
			}
		}(m)
	}

	// Wait for all goroutines in this batch to complete
	wg.Wait()

	return nil
}

func (d *DBAdapter) updateStatus(ctx context.Context, id uint, status string, errorMsg string) {
	updates := map[string]interface{}{
		"status": status,
	}
	if errorMsg != "" {
		updates["error_message"] = errorMsg
	}
	if err := d.db.WithContext(ctx).Model(&BrokerMessage{}).Where("id = ?", id).Updates(updates).Error; err != nil {
		log.Printf("DB update status for message ID %d failed: %v", id, err)
	}
}

func (d *DBAdapter) incrementRetry(ctx context.Context, id uint, errorMsg string) {
	// Back to pending for another attempt, or failed once max_retry retries
	// have been used up. Raw SQL keeps the SET order explicit (see failOrRetrySQL).
	err := d.db.WithContext(ctx).Exec(
		"UPDATE broker_messages SET "+failOrRetrySQL+", retry_count = retry_count + 1, error_message = ? WHERE id = ?",
		d.maxRetry, errorMsg, id,
	).Error
	if err != nil {
		log.Printf("DB increment retry for message ID %d failed: %v", id, err)
	}
}

func init() {
	broker.Register("db", NewDBAdapter)
}
