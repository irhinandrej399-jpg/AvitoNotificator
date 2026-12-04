package subscription

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestRemoveSubscriptionPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	conn := connectTestDB(t, ctx, newSubscriptionTestDB(t, ctx))
	store := NewStore(conn)
	const topicKey = "iphone 13"
	const firstUser, secondUser int64 = 42, 43

	saveSubscriptionForTest(t, ctx, store, firstUser, " iPhone  13 ")
	saveSubscriptionForTest(t, ctx, store, secondUser, "IPHONE 13")
	firstToken := readRemovalToken(t, ctx, conn, topicKey, firstUser)
	secondToken := readRemovalToken(t, ctx, conn, topicKey, secondUser)
	assertSubscriptionCounts(t, ctx, conn, 1, 2, 1)
	firstStartID := assertSearchOutbox(t, ctx, conn, topicKey, "StartSearch")[0]
	assertExpectedStart(t, ctx, conn, topicKey, firstStartID)

	assertRemoval(t, ctx, store, secondUser, firstToken, false)
	assertSubscriptionCounts(t, ctx, conn, 1, 2, 1)
	if _, err := store.SaveSubscription(ctx, firstUser, "iPhone 13", 40_000); err != nil {
		t.Fatal(err)
	}
	assertRemoval(t, ctx, store, firstUser, firstToken, true)
	assertSubscriptionCounts(t, ctx, conn, 1, 1, 1)
	assertExpectedStart(t, ctx, conn, topicKey, firstStartID)
	if got := readRemovalToken(t, ctx, conn, topicKey, secondUser); got != secondToken {
		t.Fatalf("remaining subscription token = %q, want %q", got, secondToken)
	}

	assertRemoval(t, ctx, store, secondUser, secondToken, true)
	assertRemoval(t, ctx, store, secondUser, secondToken, false)
	assertSubscriptionCounts(t, ctx, conn, 1, 0, 2)
	assertExpectedStart(t, ctx, conn, topicKey, "")
	assertSearchOutbox(t, ctx, conn, topicKey, "StartSearch", "StopSearch")

	if result := saveSubscriptionForTest(t, ctx, store, secondUser, " iPhone\t13 "); result != (SaveResult{TopicKey: topicKey, Status: SearchStarting}) {
		t.Fatalf("resubscription result = %+v, want %q starting", result, topicKey)
	}
	newToken := readRemovalToken(t, ctx, conn, topicKey, secondUser)
	if newToken == secondToken {
		t.Fatalf("resubscription reused the old token %q", newToken)
	}
	assertRemoval(t, ctx, store, secondUser, secondToken, false)
	assertSubscriptionCounts(t, ctx, conn, 1, 1, 3)
	commands := assertSearchOutbox(t, ctx, conn, topicKey, "StartSearch", "StopSearch", "StartSearch")
	if commands[0] == commands[2] {
		t.Fatalf("restart reused the first command ID %q", commands[0])
	}
	assertExpectedStart(t, ctx, conn, topicKey, commands[2])
}

func TestRemoveLastSubscriptionRollsBackPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	conn := connectTestDB(t, ctx, newSubscriptionTestDB(t, ctx))
	store := NewStore(conn)
	const userID int64 = 42
	topicKey := saveSubscriptionForTest(t, ctx, store, userID, "iPhone 13").TopicKey
	token := readRemovalToken(t, ctx, conn, topicKey, userID)
	startID := assertSearchOutbox(t, ctx, conn, topicKey, "StartSearch")[0]
	if _, err := conn.Exec(ctx, `ALTER TABLE command_outbox ADD CONSTRAINT reject_new_command CHECK (false) NOT VALID`); err != nil {
		t.Fatal(err)
	}
	removed, err := store.RemoveSubscription(ctx, userID, token)
	var dbErr *pgconn.PgError
	if removed || !errors.As(err, &dbErr) || dbErr.ConstraintName != "reject_new_command" {
		t.Fatalf("removed = %v, error = %v, want an outbox constraint failure", removed, err)
	}
	assertSubscriptionCounts(t, ctx, conn, 1, 1, 1)
	assertExpectedStart(t, ctx, conn, topicKey, startID)

	if _, err := conn.Exec(ctx, `ALTER TABLE command_outbox DROP CONSTRAINT reject_new_command`); err != nil {
		t.Fatal(err)
	}
	assertRemoval(t, ctx, store, userID, token, true)
	assertExpectedStart(t, ctx, conn, topicKey, "")
	assertSearchOutbox(t, ctx, conn, topicKey, "StartSearch", "StopSearch")
}

func TestConcurrentSaveAndRemovePostgres(t *testing.T) {
	t.Run("remove_first", func(t *testing.T) { testConcurrentSaveAndRemove(t, true) })
	t.Run("save_first", func(t *testing.T) { testConcurrentSaveAndRemove(t, false) })
}

func testConcurrentSaveAndRemove(t *testing.T, removeFirst bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	config := newSubscriptionTestDB(t, ctx)
	observer := connectTestDB(t, ctx, config)
	first := connectTestDB(t, ctx, config)
	second := connectTestDB(t, ctx, config)
	const existingUser, newUser int64 = 42, 43
	topicKey := saveSubscriptionForTest(t, ctx, NewStore(observer), existingUser, "iPhone 13").TopicKey
	token := readRemovalToken(t, ctx, observer, topicKey, existingUser)
	firstTx, err := first.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer firstTx.Rollback(ctx)

	save := func(store *Store) error {
		result, err := store.SaveSubscription(ctx, newUser, "IPHONE 13", 40_000)
		if err != nil || result != (SaveResult{TopicKey: topicKey, Status: SearchStarting}) {
			return fmt.Errorf("concurrent save result = %+v, error = %v", result, err)
		}
		return nil
	}
	remove := func(store *Store) error {
		removed, err := store.RemoveSubscription(ctx, existingUser, token)
		if err != nil || !removed {
			return fmt.Errorf("concurrent removal result = %v, error = %v", removed, err)
		}
		return nil
	}
	firstOperation, secondOperation := save, remove
	wantCommands := []string{"StartSearch"}
	if removeFirst {
		firstOperation, secondOperation = remove, save
		wantCommands = []string{"StartSearch", "StopSearch", "StartSearch"}
	}

	// Hold the topic lock in the outer transaction after the first store operation releases its savepoint.
	if err := firstOperation(NewStore(firstTx)); err != nil {
		t.Fatal(err)
	}
	secondPID := second.PgConn().PID()
	secondResult := make(chan error, 1)
	var secondWorker sync.WaitGroup
	defer func() {
		cancel()
		secondWorker.Wait()
	}()
	secondWorker.Go(func() { secondResult <- secondOperation(NewStore(second)) })
	waitForTopicLock(t, ctx, observer, first.PgConn().PID(), secondPID)
	if err := firstTx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-secondResult; err != nil {
		t.Fatal(err)
	}

	assertSubscriptionCounts(t, ctx, observer, 1, 1, len(wantCommands))
	readRemovalToken(t, ctx, observer, topicKey, newUser)
	commands := assertSearchOutbox(t, ctx, observer, topicKey, wantCommands...)
	assertExpectedStart(t, ctx, observer, topicKey, commands[len(commands)-1])
}

func TestRemovalTokenMigrationPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	conn := connectTestDB(t, ctx, newSubscriptionTestSchema(t, ctx))
	if _, err := conn.Exec(ctx, firstSubscriptionMigration); err != nil {
		t.Fatal(err)
	}
	store := NewStore(conn)
	const firstUser, secondUser int64 = 42, 43
	topicKey := saveSubscriptionForTest(t, ctx, store, firstUser, "iPhone 13").TopicKey
	saveSubscriptionForTest(t, ctx, store, secondUser, "iPhone 13")
	if _, err := conn.Exec(ctx, subscriptionRemovalTokenMigration); err != nil {
		t.Fatal(err)
	}
	firstToken := readRemovalToken(t, ctx, conn, topicKey, firstUser)
	secondToken := readRemovalToken(t, ctx, conn, topicKey, secondUser)
	if firstToken == secondToken {
		t.Fatalf("existing rows were given the same token %q", firstToken)
	}
	assertSubscriptionCounts(t, ctx, conn, 1, 2, 1)
	assertRemoval(t, ctx, store, firstUser, firstToken, true)
	assertSubscriptionCounts(t, ctx, conn, 1, 1, 1)
}

func waitForTopicLock(t *testing.T, ctx context.Context, observer *pgx.Conn, holderPID, waiterPID uint32) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked bool
		if err := observer.QueryRow(ctx, `SELECT $1::integer = ANY(pg_blocking_pids($2))`, holderPID, waiterPID).Scan(&blocked); err != nil {
			t.Fatalf("observe the topic lock: %v", err)
		}
		if blocked {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("the second transaction did not wait for the first: %v", ctx.Err())
		}
	}
}

func saveSubscriptionForTest(t *testing.T, ctx context.Context, store *Store, userID int64, title string) SaveResult {
	t.Helper()
	result, err := store.SaveSubscription(ctx, userID, title, 35_000)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func readRemovalToken(t *testing.T, ctx context.Context, conn *pgx.Conn, topicKey string, userID int64) string {
	t.Helper()
	var token string
	err := conn.QueryRow(ctx, `
		SELECT removal_token::text FROM subscriptions WHERE topic_key = $1 AND user_id = $2
	`, topicKey, userID).Scan(&token)
	if err != nil || token == "" {
		t.Fatalf("read removal token for %q and user %d: token = %q, error = %v", topicKey, userID, token, err)
	}
	return token
}

func assertRemoval(t *testing.T, ctx context.Context, store *Store, userID int64, token string, wantRemoved bool) {
	t.Helper()
	removed, err := store.RemoveSubscription(ctx, userID, token)
	if err != nil || removed != wantRemoved {
		t.Fatalf("remove for user %d = %v, error = %v, want %v", userID, removed, err, wantRemoved)
	}
}

func assertExpectedStart(t *testing.T, ctx context.Context, conn *pgx.Conn, topicKey, want string) {
	t.Helper()
	var got string
	err := conn.QueryRow(ctx, `
		SELECT COALESCE(expected_start_command_id::text, '') FROM search_topics WHERE topic_key = $1
	`, topicKey).Scan(&got)
	if err != nil || got != want {
		t.Fatalf("expected start ID for %q = %q, error = %v, want %q", topicKey, got, err, want)
	}
}

func assertSearchOutbox(t *testing.T, ctx context.Context, conn *pgx.Conn, topicKey string, wantTypes ...string) []string {
	t.Helper()
	rows, err := conn.Query(ctx, `SELECT topic_key, message_id::text, payload FROM command_outbox ORDER BY position`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var commandIDs []string
	for rows.Next() {
		var gotTopic, messageID string
		var payload []byte
		if err := rows.Scan(&gotTopic, &messageID, &payload); err != nil {
			t.Fatal(err)
		}
		position := len(commandIDs)
		if position >= len(wantTypes) || gotTopic != topicKey {
			t.Fatalf("unexpected outbox command at offset %d for topic %q: %s", position, gotTopic, payload)
		}
		switch wantTypes[position] {
		case "StartSearch":
			assertStartSearch(t, payload, messageID, topicKey)
		case "StopSearch":
			assertStopSearch(t, payload, messageID, topicKey)
		default:
			t.Fatalf("unexpected command type in test: %q", wantTypes[position])
		}
		commandIDs = append(commandIDs, messageID)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(commandIDs) != len(wantTypes) {
		t.Fatalf("outbox has %d commands, want %v", len(commandIDs), wantTypes)
	}
	return commandIDs
}
