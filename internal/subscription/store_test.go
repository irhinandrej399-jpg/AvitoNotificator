package subscription

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestSaveFirstSubscription(t *testing.T) {
	tx := &stubTransaction{}
	store := NewStore(stubDatabase{tx: tx})

	result, err := store.SaveSubscription(t.Context(), 42, " iPhone   13 ", 35_000)
	if err != nil {
		t.Fatal(err)
	}
	const topicKey = "iphone 13"
	want := SaveResult{TopicKey: topicKey, Status: SearchStarting}
	if result != want || !tx.committed {
		t.Fatalf("result = %+v, committed = %v, want %+v after commit", result, tx.committed, want)
	}
	wantArgs := []any{topicKey, int64(42), " iPhone   13 ", int64(3_500_000)}
	if !reflect.DeepEqual(tx.subscriptionArgs, wantArgs) {
		t.Fatalf("subscription save arguments = %v, want %v", tx.subscriptionArgs, wantArgs)
	}
	if len(tx.outboxArgs) != 3 || tx.outboxArgs[0] != "command-id" || tx.outboxArgs[1] != topicKey {
		t.Fatalf("unexpected outbox arguments: %v", tx.outboxArgs)
	}
	payload, err := json.Marshal(tx.outboxArgs[2])
	if err != nil {
		t.Fatal(err)
	}
	assertStartSearch(t, payload, "command-id", topicKey)
}

func TestSaveFirstSubscriptionRollsBackOnOutboxError(t *testing.T) {
	failure := errors.New("outbox unavailable")
	tx := &stubTransaction{outboxErr: failure}
	store := NewStore(stubDatabase{tx: tx})

	result, err := store.SaveSubscription(t.Context(), 42, "iPhone 13", 35_000)
	if !errors.Is(err, failure) || result != (SaveResult{}) {
		t.Fatalf("result = %+v, error = %v, want empty result and %v", result, err, failure)
	}
	if len(tx.subscriptionArgs) == 0 || !tx.rolledBack || tx.committed {
		t.Fatalf("subscription save arguments = %v, rollback = %v, commit = %v", tx.subscriptionArgs, tx.rolledBack, tx.committed)
	}
}

func TestSaveSubscriptionOnSharedTopic(t *testing.T) {
	for _, tt := range []struct {
		name                 string
		awaitingRegistration bool
		wantStatus           SearchStatus
	}{
		{name: "starting", awaitingRegistration: true, wantStatus: SearchStarting},
		{name: "registered", wantStatus: SearchRegistered},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tx := &stubTransaction{hasSubscribers: true, awaitingRegistration: tt.awaitingRegistration}
			const title = " \tIPHONE\u00a0 13 "
			const userID int64 = 42
			result, err := NewStore(stubDatabase{tx: tx}).SaveSubscription(t.Context(), userID, title, 40_000)
			if err != nil {
				t.Fatal(err)
			}
			want := SaveResult{TopicKey: "iphone 13", Status: tt.wantStatus}
			if result != want || !tx.committed {
				t.Fatalf("result = %+v, committed = %v, want %+v after commit", result, tx.committed, want)
			}
			wantArgs := []any{want.TopicKey, userID, title, int64(4_000_000)}
			if !reflect.DeepEqual(tx.subscriptionArgs, wantArgs) {
				t.Fatalf("subscription save arguments = %v, want %v", tx.subscriptionArgs, wantArgs)
			}
			if tx.outboxArgs != nil {
				t.Fatalf("unexpected outbox arguments: %v", tx.outboxArgs)
			}
		})
	}
}

const testRemovalToken = "f46a34a3-8472-4ccd-a7b5-796ff55b9d1c"

func TestRemoveSubscriptionChecksOwnerAndToken(t *testing.T) {
	const topicKey = "iphone 13"
	const ownerID int64 = 42
	for _, tt := range []struct {
		name        string
		userID      int64
		token       string
		ownerExists bool
		wantDelete  bool
		wantRemoved bool
	}{
		{name: "owner", userID: ownerID, token: testRemovalToken, ownerExists: true, wantDelete: true, wantRemoved: true},
		{name: "other_user", userID: 43, token: testRemovalToken, ownerExists: true},
		{name: "invalid_token", userID: ownerID, token: "invalid", ownerExists: true},
		{name: "old_token", userID: ownerID, token: "19797101-5027-4e8d-a5fe-cba6b7afc160", ownerExists: true},
		{name: "repeat", userID: ownerID, token: testRemovalToken},
		{name: "deleted_while_waiting_for_lock", userID: ownerID, token: testRemovalToken, ownerExists: true, wantDelete: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tx := &stubTransaction{hasSubscribers: true, deleteApplied: tt.wantRemoved}
			if tt.ownerExists {
				tx.removalTopic, tx.removalOwner, tx.removalToken = topicKey, ownerID, testRemovalToken
			}
			removed, err := NewStore(stubDatabase{tx: tx}).RemoveSubscription(t.Context(), tt.userID, tt.token)
			if err != nil || removed != tt.wantRemoved {
				t.Fatalf("removed = %v, error = %v, want %v", removed, err, tt.wantRemoved)
			}
			if tt.wantDelete {
				var wantToken pgtype.UUID
				if err := wantToken.Scan(testRemovalToken); err != nil {
					t.Fatal(err)
				}
				wantArgs := []any{topicKey, ownerID, wantToken}
				if !reflect.DeepEqual(tx.deleteArgs, wantArgs) {
					t.Fatalf("delete arguments = %v, want %v", tx.deleteArgs, wantArgs)
				}
			} else if tx.deleteArgs != nil {
				t.Fatalf("unexpected delete arguments: %v", tx.deleteArgs)
			}
			if tx.outboxArgs != nil {
				t.Fatalf("unexpected outbox arguments: %v", tx.outboxArgs)
			}
		})
	}
}

func TestRemoveLastSubscriptionAndRestart(t *testing.T) {
	const topicKey = "iphone 13"
	const userID int64 = 42
	removeTx := &stubTransaction{removalTopic: topicKey, removalOwner: userID, removalToken: testRemovalToken, deleteApplied: true}
	removed, err := NewStore(stubDatabase{tx: removeTx}).RemoveSubscription(t.Context(), userID, testRemovalToken)
	if err != nil || !removed || !removeTx.committed || !removeTx.clearedExpectedStart {
		t.Fatalf("removed = %v, error = %v, committed = %v, cleared expected ID = %v",
			removed, err, removeTx.committed, removeTx.clearedExpectedStart)
	}
	if len(removeTx.outboxArgs) != 3 || removeTx.outboxArgs[0] != "stop-id" || removeTx.outboxArgs[1] != topicKey {
		t.Fatalf("unexpected stop outbox arguments: %v", removeTx.outboxArgs)
	}
	payload, err := json.Marshal(removeTx.outboxArgs[2])
	if err != nil {
		t.Fatal(err)
	}
	assertStopSearch(t, payload, "stop-id", topicKey)

	restartTx := &stubTransaction{startCommandID: "restart-id"}
	result, err := NewStore(stubDatabase{tx: restartTx}).SaveSubscription(t.Context(), userID, "iPhone 13", 40_000)
	want := SaveResult{TopicKey: topicKey, Status: SearchStarting}
	if err != nil || result != want || !restartTx.committed {
		t.Fatalf("restart result = %+v, error = %v, committed = %v, want %+v", result, err, restartTx.committed, want)
	}
	if len(restartTx.outboxArgs) != 3 || restartTx.outboxArgs[0] != "restart-id" || restartTx.outboxArgs[1] != topicKey {
		t.Fatalf("unexpected restart outbox arguments: %v", restartTx.outboxArgs)
	}
	payload, err = json.Marshal(restartTx.outboxArgs[2])
	if err != nil {
		t.Fatal(err)
	}
	assertStartSearch(t, payload, "restart-id", topicKey)
}

func assertStartSearch(t *testing.T, payload []byte, messageID, topicKey string) {
	t.Helper()
	assertCommandPayload(t, payload, map[string]string{
		"type":       "StartSearch",
		"message_id": messageID,
		"topic_key":  topicKey,
		"query":      topicKey,
	})
}

func assertStopSearch(t *testing.T, payload []byte, messageID, topicKey string) {
	t.Helper()
	assertCommandPayload(t, payload, map[string]string{
		"type":       "StopSearch",
		"message_id": messageID,
		"topic_key":  topicKey,
	})
}

func assertCommandPayload(t *testing.T, payload []byte, want map[string]string) {
	t.Helper()
	var got map[string]string
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("command payload = %v, want %v", got, want)
	}
}

type stubDatabase struct {
	tx pgx.Tx
}

func (db stubDatabase) Begin(context.Context) (pgx.Tx, error) {
	return db.tx, nil
}

type stubTransaction struct {
	pgx.Tx
	hasSubscribers       bool
	awaitingRegistration bool
	subscriptionArgs     []any
	removalTopic         string
	removalOwner         int64
	removalToken         string
	deleteApplied        bool
	deleteArgs           []any
	clearedExpectedStart bool
	startCommandID       string
	outboxArgs           []any
	outboxErr            error
	committed            bool
	rolledBack           bool
}

func (tx *stubTransaction) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	switch sql := strings.TrimSpace(sql); {
	case strings.HasPrefix(sql, "SELECT expected_start_command_id"):
		return stubRow[bool]{value: tx.awaitingRegistration}
	case strings.HasPrefix(sql, "SELECT topic.topic_key"):
		if args[0].(pgtype.UUID).String() != tx.removalToken || args[1].(int64) != tx.removalOwner {
			return stubRow[string]{err: pgx.ErrNoRows}
		}
		return stubRow[string]{value: tx.removalTopic}
	case strings.HasPrefix(sql, "SELECT EXISTS"):
		return stubRow[bool]{value: tx.hasSubscribers}
	case strings.HasPrefix(sql, "UPDATE search_topics SET expected_start_command_id = NULL"):
		tx.clearedExpectedStart = true
		return stubRow[string]{value: "stop-id"}
	case strings.HasPrefix(sql, "UPDATE search_topics"):
		if tx.startCommandID != "" {
			return stubRow[string]{value: tx.startCommandID}
		}
		return stubRow[string]{value: "command-id"}
	default:
		panic("unexpected query: " + sql)
	}
}

func (tx *stubTransaction) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	switch sql := strings.TrimSpace(sql); {
	case strings.HasPrefix(sql, "INSERT INTO search_topics"):
		return pgconn.CommandTag{}, nil
	case strings.HasPrefix(sql, "INSERT INTO subscriptions"):
		tx.subscriptionArgs = args
		return pgconn.CommandTag{}, nil
	case strings.HasPrefix(sql, "DELETE FROM subscriptions"):
		tx.deleteArgs = args
		if tx.deleteApplied {
			return pgconn.NewCommandTag("DELETE 1"), nil
		}
		return pgconn.NewCommandTag("DELETE 0"), nil
	case strings.HasPrefix(sql, "INSERT INTO command_outbox"):
		tx.outboxArgs = args
		return pgconn.CommandTag{}, tx.outboxErr
	default:
		panic("unexpected statement: " + sql)
	}
}

func (tx *stubTransaction) Commit(context.Context) error {
	tx.committed = true
	return nil
}

func (tx *stubTransaction) Rollback(context.Context) error {
	if tx.committed || tx.rolledBack {
		return pgx.ErrTxClosed
	}
	tx.rolledBack = true
	return nil
}

type stubRow[T any] struct {
	value T
	err   error
}

func (row stubRow[T]) Scan(dest ...any) error {
	if row.err != nil {
		return row.err
	}
	*dest[0].(*T) = row.value
	return nil
}
