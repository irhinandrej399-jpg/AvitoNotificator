package subscription

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestApplyListingVersionFound(t *testing.T) {
	for _, tt := range []struct {
		name             string
		priceKopecks     int64
		duplicateMessage bool
		inserted         pgconn.CommandTag
	}{
		{name: "below_limit", priceKopecks: 3_000_000, inserted: pgconn.NewCommandTag("INSERT 0 1")},
		{name: "at_limit", priceKopecks: 3_500_000, inserted: pgconn.NewCommandTag("INSERT 0 1")},
		{name: "above_limit", priceKopecks: 3_500_001, inserted: pgconn.NewCommandTag("INSERT 0 0")},
		{name: "same_message", priceKopecks: 3_000_000, duplicateMessage: true},
		{name: "same_version_with_new_message", priceKopecks: 3_000_000, inserted: pgconn.NewCommandTag("INSERT 0 0")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			event := ListingVersionFound{
				MessageID: "message-id", TopicKey: "iphone 13", ListingID: "listing-42",
				ListingVersion: 1, PriceKopecks: tt.priceKopecks, URL: "https://example.com/listings/42",
			}
			tx := &listingTransaction{duplicateMessage: tt.duplicateMessage, inserted: tt.inserted}
			if err := NewStore(stubDatabase{tx: tx}).ApplyListingVersionFound(t.Context(), event); err != nil {
				t.Fatal(err)
			}
			if !tx.committed || tx.messageID != event.MessageID {
				t.Fatalf("committed = %v, recorded message = %q, want committed message %q", tx.committed, tx.messageID, event.MessageID)
			}
			var wantArgs []any
			if !tt.duplicateMessage {
				wantArgs = []any{event.TopicKey, event.ListingID, event.ListingVersion, event.PriceKopecks, event.URL}
			}
			if !reflect.DeepEqual(tx.notificationArgs, wantArgs) {
				t.Fatalf("notification arguments = %v, want %v", tx.notificationArgs, wantArgs)
			}
		})
	}
}

type listingTransaction struct {
	stubTransaction
	duplicateMessage bool
	inserted         pgconn.CommandTag
	messageID        string
	notificationArgs []any
}

func (tx *listingTransaction) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	switch sql := strings.TrimSpace(sql); {
	case strings.HasPrefix(sql, "INSERT INTO processed_events"):
		tx.messageID = args[0].(string)
		if tx.duplicateMessage {
			return pgconn.NewCommandTag("INSERT 0 0"), nil
		}
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	case strings.HasPrefix(sql, "INSERT INTO listing_notifications"):
		tx.notificationArgs = args
		return tx.inserted, nil
	default:
		panic("unexpected statement: " + sql)
	}
}
