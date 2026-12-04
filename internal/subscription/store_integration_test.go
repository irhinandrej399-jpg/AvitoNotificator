package subscription

import (
	"context"
	_ "embed"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

//go:embed migrations/0001_create_subscription.up.sql
var firstSubscriptionMigration string

//go:embed migrations/0002_add_subscription_removal_token.up.sql
var subscriptionRemovalTokenMigration string

//go:embed migrations/0003_create_listing_notifications.up.sql
var listingNotificationsMigration string

func TestSaveFirstSubscriptionPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	const userID int64 = 42
	config := newSubscriptionTestDB(t, ctx)
	conn := connectTestDB(t, ctx, config)
	const requestedTitle = " iPhone   13 "
	result, err := NewStore(conn).SaveSubscription(ctx, userID, requestedTitle, 35_000)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != SearchStarting || result.TopicKey != "iphone 13" {
		t.Fatalf("unexpected save result: %+v", result)
	}
	if err := conn.Close(ctx); err != nil {
		t.Fatal(err)
	}
	conn = connectTestDB(t, ctx, config)

	var topicKey, expectedID, messageID string
	var payload []byte
	err = conn.QueryRow(ctx, `
		SELECT topic.topic_key, topic.expected_start_command_id::text, outbox.message_id::text, outbox.payload
		FROM subscriptions AS subscription
		JOIN search_topics AS topic ON topic.topic_key = subscription.topic_key
		JOIN command_outbox AS outbox ON outbox.topic_key = topic.topic_key
		WHERE subscription.topic_key = $1 AND subscription.user_id = $2
	`, result.TopicKey, userID).Scan(&topicKey, &expectedID, &messageID, &payload)
	if err != nil {
		t.Fatalf("read subscription and outbox after reconnect: %v", err)
	}
	if expectedID != messageID {
		t.Fatalf("topic %q has expected command %q, outbox has command %q", topicKey, expectedID, messageID)
	}
	if topicKey != "iphone 13" {
		t.Fatalf("topic key = %q, want iphone 13", topicKey)
	}
	assertStartSearch(t, payload, messageID, topicKey)

	var recipientID, maxPriceKopecks int64
	var savedTitle string
	err = conn.QueryRow(ctx, `
		SELECT user_id, requested_title, max_price_kopecks
		FROM subscriptions
		WHERE topic_key = $1 AND max_price_kopecks >= $2
	`, topicKey, int64(3_500_000)).Scan(&recipientID, &savedTitle, &maxPriceKopecks)
	if err != nil || recipientID != userID || savedTitle != requestedTitle || maxPriceKopecks != 3_500_000 {
		t.Fatalf("matching recipient = %d, title = %q, limit = %d, error = %v", recipientID, savedTitle, maxPriceKopecks, err)
	}
	_, err = conn.Exec(ctx, `
		INSERT INTO subscriptions (topic_key, user_id, requested_title, max_price_kopecks)
		VALUES ($1, $2, $3, $4)
	`, topicKey, userID, requestedTitle, maxPriceKopecks)
	var dbErr *pgconn.PgError
	if !errors.As(err, &dbErr) || dbErr.Code != "23505" || dbErr.ConstraintName != "subscriptions_pkey" {
		t.Fatalf("duplicate topic and user: %v, want primary key violation", err)
	}

	if _, err := conn.Exec(ctx, `ALTER TABLE command_outbox ADD CONSTRAINT reject_new_command CHECK (false) NOT VALID`); err != nil {
		t.Fatalf("install outbox failure: %v", err)
	}
	failedResult, err := NewStore(conn).SaveSubscription(ctx, userID, "MacBook", 40_000)
	if !errors.As(err, &dbErr) || dbErr.ConstraintName != "reject_new_command" || failedResult != (SaveResult{}) {
		t.Fatalf("result = %+v, error = %v, want outbox constraint failure and empty result", failedResult, err)
	}
	if err := conn.Close(ctx); err != nil {
		t.Fatal(err)
	}
	conn = connectTestDB(t, ctx, config)
	assertSubscriptionCounts(t, ctx, conn, 1, 1, 1)
}

func TestSaveSharedSubscriptionPostgres(t *testing.T) {
	t.Run("new_topic", func(t *testing.T) {
		testSaveSharedSubscriptionPostgres(t, false)
	})
	t.Run("existing_empty_topic", func(t *testing.T) {
		testSaveSharedSubscriptionPostgres(t, true)
	})
}

func testSaveSharedSubscriptionPostgres(t *testing.T, existingTopic bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	config := newSubscriptionTestDB(t, ctx)
	conn := connectTestDB(t, ctx, config)
	first := connectTestDB(t, ctx, config)
	second := connectTestDB(t, ctx, config)
	const topicKey = "iphone 13"
	if existingTopic {
		if _, err := conn.Exec(ctx, `INSERT INTO search_topics (topic_key) VALUES ($1)`, topicKey); err != nil {
			t.Fatal(err)
		}
	}

	// Hold the first save at its outbox write so the other save must overlap it.
	blocker, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	if _, err := blocker.Exec(ctx, `LOCK TABLE command_outbox IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	type saveOutcome struct {
		result SaveResult
		err    error
	}
	outcomes := make(chan saveOutcome, 2)
	save := func(conn *pgx.Conn, userID int64, title string, limit int64) {
		result, err := NewStore(conn).SaveSubscription(ctx, userID, title, limit)
		outcomes <- saveOutcome{result, err}
	}
	firstPID, secondPID := first.PgConn().PID(), second.PgConn().PID()
	var saves sync.WaitGroup
	defer func() {
		cancel()
		saves.Wait()
	}()
	saves.Go(func() { save(first, 42, " iPhone  13 ", 35_000) })
	saves.Go(func() { save(second, 43, "IPHONE\t13", 40_000) })
	waitForBlockedTransactions(t, ctx, blocker, firstPID, secondPID)
	if err := blocker.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	wantStarting := SaveResult{TopicKey: topicKey, Status: SearchStarting}
	for range 2 {
		outcome := <-outcomes
		if outcome.err != nil || outcome.result != wantStarting {
			t.Fatalf("concurrent save = %+v, error = %v, want %+v", outcome.result, outcome.err, wantStarting)
		}
	}
	assertSubscriptionCounts(t, ctx, conn, 1, 2, 1)

	const updatedTitle = "iPHONE 13"
	store := NewStore(conn)
	result, err := store.SaveSubscription(ctx, 42, updatedTitle, 37_000)
	if err != nil || result != wantStarting {
		t.Fatalf("repeat save = %+v, error = %v, want %+v", result, err, wantStarting)
	}
	assertSubscriptionCounts(t, ctx, conn, 1, 2, 1)
	var savedTitle string
	var limit, otherLimit int64
	if err := conn.QueryRow(ctx, `
		SELECT changed.requested_title, changed.max_price_kopecks, other.max_price_kopecks
		FROM subscriptions AS changed
		JOIN subscriptions AS other ON other.topic_key = changed.topic_key AND other.user_id = 43
		WHERE changed.topic_key = $1 AND changed.user_id = 42
	`, topicKey).Scan(&savedTitle, &limit, &otherLimit); err != nil {
		t.Fatal(err)
	}
	if savedTitle != updatedTitle || limit != 3_700_000 || otherLimit != 4_000_000 {
		t.Fatalf("saved title = %q, limit = %d, other subscriber's limit = %d", savedTitle, limit, otherLimit)
	}

	if _, err := conn.Exec(ctx, `UPDATE search_topics SET expected_start_command_id = NULL WHERE topic_key = $1`, topicKey); err != nil {
		t.Fatalf("set registered topic state: %v", err)
	}
	result, err = store.SaveSubscription(ctx, 44, "iPhone 13", 38_000)
	wantRegistered := SaveResult{TopicKey: topicKey, Status: SearchRegistered}
	if err != nil || result != wantRegistered {
		t.Fatalf("save on registered topic = %+v, error = %v, want %+v", result, err, wantRegistered)
	}
	assertSubscriptionCounts(t, ctx, conn, 1, 3, 1)
}

func waitForBlockedTransactions(t *testing.T, ctx context.Context, tx pgx.Tx, firstPID, secondPID uint32) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var bothBlocked bool
		if err := tx.QueryRow(ctx, `
			SELECT cardinality(pg_blocking_pids($1)) > 0 AND cardinality(pg_blocking_pids($2)) > 0
		`, firstPID, secondPID).Scan(&bothBlocked); err != nil {
			t.Fatalf("observe concurrent transactions: %v", err)
		}
		if bothBlocked {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("both transactions did not reach their database locks: %v", ctx.Err())
		}
	}
}

func assertSubscriptionCounts(t *testing.T, ctx context.Context, conn *pgx.Conn, wantTopics, wantSubscriptions, wantCommands int) {
	t.Helper()
	var topics, subscriptions, commands int
	err := conn.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM search_topics),
		       (SELECT count(*) FROM subscriptions),
		       (SELECT count(*) FROM command_outbox)
	`).Scan(&topics, &subscriptions, &commands)
	if err != nil || topics != wantTopics || subscriptions != wantSubscriptions || commands != wantCommands {
		t.Fatalf("counts (topics, subscriptions, commands) = (%d, %d, %d), error = %v, want (%d, %d, %d)",
			topics, subscriptions, commands, err, wantTopics, wantSubscriptions, wantCommands)
	}
}

func newSubscriptionTestDB(t *testing.T, ctx context.Context) *pgx.ConnConfig {
	t.Helper()
	config := newSubscriptionTestSchema(t, ctx)
	conn := connectTestDB(t, ctx, config)
	for _, migration := range []string{firstSubscriptionMigration, subscriptionRemovalTokenMigration, listingNotificationsMigration} {
		if _, err := conn.Exec(ctx, migration); err != nil {
			t.Fatalf("apply subscription migration: %v", err)
		}
	}
	return config
}

func newSubscriptionTestSchema(t *testing.T, ctx context.Context) *pgx.ConnConfig {
	t.Helper()
	dsn := os.Getenv("SUBSCRIPTION_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set SUBSCRIPTION_TEST_DATABASE_URL to a subscription test database")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin := connectTestDB(t, ctx, config)
	var schema string
	if err := admin.QueryRow(ctx, `SELECT 'subscription_test_' || replace(gen_random_uuid()::text, '-', '')`).Scan(&schema); err != nil {
		t.Fatalf("generate test schema name: %v", err)
	}
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+identifier); err != nil {
		t.Fatalf("create test schema: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, `DROP SCHEMA `+identifier+` CASCADE`); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
	})
	config.RuntimeParams["search_path"] = schema
	return config
}

func connectTestDB(t *testing.T, ctx context.Context, config *pgx.ConnConfig) *pgx.Conn {
	t.Helper()
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := conn.Close(ctx); err != nil {
			t.Errorf("close database connection: %v", err)
		}
	})
	return conn
}
