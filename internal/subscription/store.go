package subscription

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type transactionBeginner interface {
	Begin(context.Context) (pgx.Tx, error)
}

type Store struct {
	db transactionBeginner
}

func NewStore(db transactionBeginner) *Store {
	return &Store{db: db}
}

type SearchStatus string

const (
	SearchStarting   SearchStatus = "starting"
	SearchRegistered SearchStatus = "registered"
)

type SaveResult struct {
	TopicKey string
	Status   SearchStatus
}

type searchCommand struct {
	Type      string `json:"type"`
	MessageID string `json:"message_id"`
	TopicKey  string `json:"topic_key"`
	Query     string `json:"query,omitempty"`
}

// SaveSubscription saves a user's subscription and queues a search when the topic gains its first subscriber.
func (s *Store) SaveSubscription(ctx context.Context, userID int64, requestedTitle string, maxPriceRubles int64) (SaveResult, error) {
	topicKey := strings.ToLower(strings.Join(strings.Fields(requestedTitle), " "))
	if topicKey == "" {
		return SaveResult{}, errors.New("search title is required")
	}
	if userID <= 0 {
		return SaveResult{}, errors.New("user ID must be positive")
	}
	const kopecksPerRuble = 100
	if maxPriceRubles < 0 || maxPriceRubles > math.MaxInt64/kopecksPerRuble {
		return SaveResult{}, errors.New("price limit is out of range")
	}
	maxPriceKopecks := maxPriceRubles * kopecksPerRuble

	status := SearchStarting
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO search_topics (topic_key) VALUES ($1)
			ON CONFLICT (topic_key) DO NOTHING
		`, topicKey); err != nil {
			return fmt.Errorf("insert search topic: %w", err)
		}
		var awaitingRegistration bool
		if err := tx.QueryRow(ctx, `
			SELECT expected_start_command_id IS NOT NULL
			FROM search_topics WHERE topic_key = $1 FOR UPDATE
		`, topicKey).Scan(&awaitingRegistration); err != nil {
			return fmt.Errorf("lock search topic: %w", err)
		}
		// Read subscribers in a new statement after acquiring the topic lock.
		hasSubscribers, err := hasTopicSubscribers(ctx, tx, topicKey)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO subscriptions (topic_key, user_id, requested_title, max_price_kopecks)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (topic_key, user_id) DO UPDATE
			SET requested_title = EXCLUDED.requested_title,
			    max_price_kopecks = EXCLUDED.max_price_kopecks
		`, topicKey, userID, requestedTitle, maxPriceKopecks); err != nil {
			return fmt.Errorf("upsert subscription: %w", err)
		}
		if !hasSubscribers {
			return enqueueStartSearch(ctx, tx, topicKey)
		}
		if !awaitingRegistration {
			status = SearchRegistered
		}
		return nil
	})
	if err != nil {
		return SaveResult{}, fmt.Errorf("save subscription: %w", err)
	}
	return SaveResult{TopicKey: topicKey, Status: status}, nil
}

func enqueueStartSearch(ctx context.Context, tx pgx.Tx, topicKey string) error {
	command := searchCommand{Type: "StartSearch", TopicKey: topicKey, Query: topicKey}
	if err := tx.QueryRow(ctx, `
		UPDATE search_topics SET expected_start_command_id = gen_random_uuid()
		WHERE topic_key = $1
		RETURNING expected_start_command_id::text
	`, topicKey).Scan(&command.MessageID); err != nil {
		return fmt.Errorf("set expected start command: %w", err)
	}
	return enqueueSearchCommand(ctx, tx, command)
}

// RemoveSubscription removes the subscription matched by the acting user and removal token.
// It returns false for a missing subscription, an invalid token, or a token owned by another user.
func (s *Store) RemoveSubscription(ctx context.Context, userID int64, removalToken string) (bool, error) {
	var token pgtype.UUID
	if userID <= 0 || token.Scan(removalToken) != nil {
		return false, nil
	}

	var removed bool
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var topicKey string
		err := tx.QueryRow(ctx, `
			SELECT topic.topic_key
			FROM search_topics AS topic
			JOIN subscriptions AS subscription ON subscription.topic_key = topic.topic_key
			WHERE subscription.removal_token = $1 AND subscription.user_id = $2
			FOR UPDATE OF topic
		`, token, userID).Scan(&topicKey)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("lock search topic for removal: %w", err)
		}
		// Recheck the token after locking the topic. The matched row may have been deleted while waiting.
		deleted, err := tx.Exec(ctx, `
			DELETE FROM subscriptions WHERE topic_key = $1 AND user_id = $2 AND removal_token = $3
		`, topicKey, userID, token)
		if err != nil {
			return fmt.Errorf("delete subscription: %w", err)
		}
		removed = deleted.RowsAffected() == 1
		if !removed {
			return nil
		}
		hasSubscribers, err := hasTopicSubscribers(ctx, tx, topicKey)
		if err != nil || hasSubscribers {
			return err
		}
		return enqueueStopSearch(ctx, tx, topicKey)
	})
	if err != nil {
		return false, fmt.Errorf("remove subscription: %w", err)
	}
	return removed, nil
}

func hasTopicSubscribers(ctx context.Context, tx pgx.Tx, topicKey string) (bool, error) {
	var hasSubscribers bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM subscriptions WHERE topic_key = $1)
	`, topicKey).Scan(&hasSubscribers); err != nil {
		return false, fmt.Errorf("check search subscribers: %w", err)
	}
	return hasSubscribers, nil
}

func enqueueStopSearch(ctx context.Context, tx pgx.Tx, topicKey string) error {
	command := searchCommand{Type: "StopSearch", TopicKey: topicKey}
	if err := tx.QueryRow(ctx, `
		UPDATE search_topics SET expected_start_command_id = NULL
		WHERE topic_key = $1
		RETURNING gen_random_uuid()::text
	`, topicKey).Scan(&command.MessageID); err != nil {
		return fmt.Errorf("clear expected start command: %w", err)
	}
	return enqueueSearchCommand(ctx, tx, command)
}

func enqueueSearchCommand(ctx context.Context, tx pgx.Tx, command searchCommand) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO command_outbox (message_id, topic_key, payload)
		VALUES ($1, $2, $3)
	`, command.MessageID, command.TopicKey, command); err != nil {
		return fmt.Errorf("enqueue %s: %w", command.Type, err)
	}
	return nil
}
