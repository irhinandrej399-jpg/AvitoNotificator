package subscription

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestApplyListingVersionFoundPricePostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	config := newSubscriptionTestDB(t, ctx)
	conn := connectTestDB(t, ctx, config)
	store := NewStore(conn)
	const userID int64 = 42
	saveSubscriptionForTest(t, ctx, store, userID, "iPhone 13")
	saveSubscriptionForTest(t, ctx, store, 43, "MacBook")
	if _, err := store.SaveSubscription(ctx, 44, "iPhone 13", 29_999); err != nil {
		t.Fatal(err)
	}

	var want []queuedListing
	for i, price := range []int64{3_000_000, 3_200_000, 3_500_000, 3_500_001} {
		version := int64(i + 1)
		event := testListingEvent(fmt.Sprintf("event-%d", version), version, price)
		applyListingEvent(t, ctx, store, event)
		if i < 3 {
			want = append(want, listingForUser(event, userID))
		}
	}
	assertQueuedListings(t, ctx, conn, want...)
	assertProcessedEvents(t, ctx, conn, "event-1", "event-2", "event-3", "event-4")
}

func TestApplyListingVersionFoundAfterResubscriptionPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	config := newSubscriptionTestDB(t, ctx)
	conn := connectTestDB(t, ctx, config)
	store := NewStore(conn)
	const userID int64 = 42
	event := testListingEvent("first-event", 1, 3_500_000)
	saveSubscriptionForTest(t, ctx, store, userID, "iPhone 13")
	token := readRemovalToken(t, ctx, conn, event.TopicKey, userID)
	assertRemoval(t, ctx, store, userID, token, true)

	applyListingEvent(t, ctx, store, event)
	assertQueuedListings(t, ctx, conn)
	assertProcessedEvents(t, ctx, conn, "first-event")

	if result := saveSubscriptionForTest(t, ctx, store, userID, "iPhone 13"); result.Status != SearchStarting {
		t.Fatalf("resubscription status = %q, want %q", result.Status, SearchStarting)
	}
	applyListingEvent(t, ctx, store, event)
	assertQueuedListings(t, ctx, conn)

	event.MessageID = "second-event"
	applyListingEvent(t, ctx, store, event)
	assertQueuedListings(t, ctx, conn, listingForUser(event, userID))

	const newUserID int64 = 43
	saveSubscriptionForTest(t, ctx, store, newUserID, "iPhone 13")
	applyListingEvent(t, ctx, store, event)
	assertQueuedListings(t, ctx, conn, listingForUser(event, userID))
	event.MessageID = "third-event"
	applyListingEvent(t, ctx, store, event)
	want := []queuedListing{listingForUser(event, userID), listingForUser(event, newUserID)}
	assertQueuedListings(t, ctx, conn, want...)
	assertProcessedEvents(t, ctx, conn, "first-event", "second-event", "third-event")

	token = readRemovalToken(t, ctx, conn, event.TopicKey, userID)
	assertRemoval(t, ctx, store, userID, token, true)
	assertQueuedListings(t, ctx, conn, want...)
}

func TestApplyListingVersionFoundConcurrentPostgres(t *testing.T) {
	for _, tt := range []struct {
		name       string
		messageIDs []string
	}{
		{name: "same_message", messageIDs: []string{"first-event", "first-event"}},
		{name: "same_version_with_new_message", messageIDs: []string{"first-event", "second-event"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			config := newSubscriptionTestDB(t, ctx)
			conn := connectTestDB(t, ctx, config)
			first := connectTestDB(t, ctx, config)
			second := connectTestDB(t, ctx, config)
			firstPID, secondPID := first.PgConn().PID(), second.PgConn().PID()
			store := NewStore(conn)
			saveSubscriptionForTest(t, ctx, store, 42, "iPhone 13")
			saveSubscriptionForTest(t, ctx, store, 43, "iPhone 13")

			blocker, err := conn.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer blocker.Rollback(ctx)
			if _, err := blocker.Exec(ctx, `LOCK TABLE listing_notifications IN ACCESS EXCLUSIVE MODE`); err != nil {
				t.Fatal(err)
			}
			firstEvent := testListingEvent(tt.messageIDs[0], 1, 3_500_000)
			secondEvent := firstEvent
			secondEvent.MessageID = tt.messageIDs[1]
			results := make(chan error, 2)
			var deliveries sync.WaitGroup
			defer func() {
				cancel()
				deliveries.Wait()
			}()
			deliveries.Go(func() { results <- NewStore(first).ApplyListingVersionFound(ctx, firstEvent) })
			deliveries.Go(func() { results <- NewStore(second).ApplyListingVersionFound(ctx, secondEvent) })
			waitForBlockedTransactions(t, ctx, blocker, firstPID, secondPID)
			if err := blocker.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := <-results; err != nil {
					t.Fatal(err)
				}
			}
			assertQueuedListings(t, ctx, conn, listingForUser(firstEvent, 42), listingForUser(firstEvent, 43))
			assertProcessedEvents(t, ctx, conn, slices.Compact(tt.messageIDs)...)
		})
	}
}

func TestApplyListingVersionFoundRollsBackPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	config := newSubscriptionTestDB(t, ctx)
	conn := connectTestDB(t, ctx, config)
	store := NewStore(conn)
	saveSubscriptionForTest(t, ctx, store, 42, "iPhone 13")
	saveSubscriptionForTest(t, ctx, store, 43, "iPhone 13")

	if _, err := conn.Exec(ctx, `
		CREATE FUNCTION reject_listing_notification() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'listing notification rejected at commit';
		END;
		$$;
		CREATE CONSTRAINT TRIGGER reject_notification_at_commit
		AFTER INSERT ON listing_notifications DEFERRABLE INITIALLY DEFERRED
		FOR EACH ROW EXECUTE FUNCTION reject_listing_notification();
	`); err != nil {
		t.Fatal(err)
	}
	event := testListingEvent("retry-event", 1, 3_500_000)
	err := store.ApplyListingVersionFound(ctx, event)
	var dbErr *pgconn.PgError
	if !errors.As(err, &dbErr) || dbErr.Message != "listing notification rejected at commit" {
		t.Fatalf("apply event = %v, want deferred trigger error", err)
	}
	reader := connectTestDB(t, ctx, config)
	assertQueuedListings(t, ctx, reader)
	assertProcessedEvents(t, ctx, reader)

	if _, err := conn.Exec(ctx, `DROP TRIGGER reject_notification_at_commit ON listing_notifications`); err != nil {
		t.Fatal(err)
	}
	applyListingEvent(t, ctx, store, event)
	assertQueuedListings(t, ctx, reader, listingForUser(event, 42), listingForUser(event, 43))
	assertProcessedEvents(t, ctx, reader, "retry-event")
}

func testListingEvent(messageID string, version, priceKopecks int64) ListingVersionFound {
	return ListingVersionFound{
		MessageID: messageID, TopicKey: "iphone 13", ListingID: "listing-42",
		ListingVersion: version, PriceKopecks: priceKopecks, URL: fmt.Sprintf("https://example.com/listings/42?v=%d", version),
	}
}

func applyListingEvent(t *testing.T, ctx context.Context, store *Store, event ListingVersionFound) {
	t.Helper()
	if err := store.ApplyListingVersionFound(ctx, event); err != nil {
		t.Fatalf("apply %q: %v", event.MessageID, err)
	}
}

type queuedListing struct {
	TopicKey       string
	UserID         int64
	ListingID      string
	ListingVersion int64
	PriceKopecks   int64
	URL            string
}

func listingForUser(event ListingVersionFound, userID int64) queuedListing {
	return queuedListing{
		TopicKey: event.TopicKey, UserID: userID, ListingID: event.ListingID,
		ListingVersion: event.ListingVersion, PriceKopecks: event.PriceKopecks, URL: event.URL,
	}
}

func assertQueuedListings(t *testing.T, ctx context.Context, conn *pgx.Conn, want ...queuedListing) {
	t.Helper()
	rows, err := conn.Query(ctx, `
		SELECT topic_key, user_id, listing_id, listing_version, price_kopecks, url
		FROM listing_notifications ORDER BY topic_key, user_id, listing_id, listing_version
	`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[queuedListing])
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("queued listings = %+v, error = %v, want %+v", got, err, want)
	}
}

func assertProcessedEvents(t *testing.T, ctx context.Context, conn *pgx.Conn, want ...string) {
	t.Helper()
	rows, err := conn.Query(ctx, `SELECT message_id FROM processed_events ORDER BY message_id`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("processed events = %v, error = %v, want %v", got, err, want)
	}
}
