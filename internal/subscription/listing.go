package subscription

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

type ListingVersionFound struct {
	MessageID      string
	TopicKey       string
	ListingID      string
	ListingVersion int64
	PriceKopecks   int64
	URL            string
}

// ApplyListingVersionFound queues notifications for current matching subscriptions.
// A processed message ID is skipped even if it originally had no recipients.
func (s *Store) ApplyListingVersionFound(ctx context.Context, event ListingVersionFound) error {
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		processed, err := tx.Exec(ctx, `
			INSERT INTO processed_events (message_id) VALUES ($1)
			ON CONFLICT (message_id) DO NOTHING
		`, event.MessageID)
		if err != nil {
			return fmt.Errorf("record processed event: %w", err)
		}
		if processed.RowsAffected() == 0 {
			return nil
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO listing_notifications (topic_key, user_id, listing_id, listing_version, price_kopecks, url)
			SELECT topic_key, user_id, $2, $3, $4, $5
			FROM subscriptions
			WHERE topic_key = $1 AND max_price_kopecks >= $4
			ORDER BY user_id
			ON CONFLICT (topic_key, user_id, listing_id, listing_version) DO NOTHING
		`, event.TopicKey, event.ListingID, event.ListingVersion, event.PriceKopecks, event.URL); err != nil {
			return fmt.Errorf("queue listing notifications: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("apply listing version found: %w", err)
	}
	return nil
}
