package listingsource

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

type Card struct {
	ID          string    `json:"id"`
	URL         string    `json:"url"`
	PublishedAt time.Time `json:"published_at"`
	PriceRub    *int64    `json:"price_rub"`
}

type Page struct {
	Listings []Card `json:"listings"`
	NextPage *int   `json:"next_page"`
}

type priceChange struct {
	At       time.Time `json:"at"`
	PriceRub *int64    `json:"price_rub"`
}

type listing struct {
	Card
	PriceChanges []priceChange `json:"price_changes"`
	TimeoutUntil time.Time     `json:"timeout_until"`
	RemovedAt    time.Time     `json:"removed_at"`
}

type pageRequest struct {
	Query string `json:"query"`
	Page  int    `json:"page"`
}

type scenario struct {
	StartAt    time.Time           `json:"start_at"`
	PageSize   int                 `json:"page_size"`
	Listings   []listing           `json:"listings"`
	Searches   map[string][]string `json:"searches"`
	PageErrors []pageRequest       `json:"page_errors"`
}

type Source struct {
	pageSize int
	listings map[string]listing
	searches map[string][]string

	mu         sync.RWMutex
	now        time.Time
	pageErrors map[pageRequest]struct{}
}

// Load starts a fresh source at the time and fault settings in the scenario.
func Load(r io.Reader) (*Source, error) {
	var config scenario
	if err := decodeJSON(r, &config); err != nil {
		return nil, fmt.Errorf("decode scenario: %w", err)
	}
	if config.StartAt.IsZero() || config.PageSize < 1 {
		return nil, errors.New("scenario requires start_at and a positive page_size")
	}

	source := &Source{
		pageSize:   config.PageSize,
		listings:   make(map[string]listing, len(config.Listings)),
		searches:   make(map[string][]string, len(config.Searches)),
		now:        config.StartAt,
		pageErrors: make(map[pageRequest]struct{}, len(config.PageErrors)),
	}
	for _, entry := range config.Listings {
		if err := entry.validate(); err != nil {
			return nil, fmt.Errorf("listing %q: %w", entry.ID, err)
		}
		if _, exists := source.listings[entry.ID]; exists {
			return nil, fmt.Errorf("duplicate listing ID %q", entry.ID)
		}
		source.listings[entry.ID] = entry
	}
	for query, ids := range config.Searches {
		if err := source.addSearch(query, ids); err != nil {
			return nil, err
		}
	}
	for _, request := range config.PageErrors {
		request.Query = normalizeQuery(request.Query)
		if _, exists := source.searches[request.Query]; !exists || request.Page < 1 {
			return nil, fmt.Errorf("invalid page error for query %q, page %d", request.Query, request.Page)
		}
		source.pageErrors[request] = struct{}{}
	}
	return source, nil
}

func decodeJSON(r io.Reader, target any) error {
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return errors.New("expected a single JSON value")
	}
	return nil
}

func (entry listing) validate() error {
	if strings.TrimSpace(entry.ID) == "" || entry.PublishedAt.IsZero() {
		return errors.New("id and published_at are required")
	}
	address, err := url.Parse(entry.URL)
	if err != nil || address.Hostname() == "" || (address.Scheme != "http" && address.Scheme != "https") {
		return errors.New("url must be an absolute HTTP or HTTPS URL")
	}
	if entry.PriceRub != nil && *entry.PriceRub < 0 {
		return errors.New("price_rub must be nonnegative or null")
	}
	if !entry.RemovedAt.IsZero() && entry.RemovedAt.Before(entry.PublishedAt) {
		return errors.New("removed_at must be at or after published_at")
	}
	previous := entry.PublishedAt
	for _, change := range entry.PriceChanges {
		if !change.At.After(previous) || (change.PriceRub != nil && *change.PriceRub < 0) {
			return errors.New("price changes must have nonnegative or null prices and times strictly increasing after publication")
		}
		previous = change.At
	}
	return nil
}

func normalizeQuery(query string) string {
	return strings.Join(strings.Fields(strings.ToLower(query)), " ")
}

func (source *Source) addSearch(query string, ids []string) error {
	query = normalizeQuery(query)
	if query == "" {
		return errors.New("search query must not be empty")
	}
	if _, exists := source.searches[query]; exists {
		return fmt.Errorf("duplicate normalized query %q", query)
	}
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, exists := source.listings[id]; !exists {
			return fmt.Errorf("query %q refers to unknown listing %q", query, id)
		}
		if _, exists := seen[id]; exists {
			return fmt.Errorf("query %q repeats listing %q", query, id)
		}
		seen[id] = struct{}{}
	}
	slices.SortFunc(ids, func(a, b string) int {
		if byTime := source.listings[b].PublishedAt.Compare(source.listings[a].PublishedAt); byTime != 0 {
			return byTime
		}
		return strings.Compare(a, b)
	})
	source.searches[query] = ids
	return nil
}

func (entry listing) removed(at time.Time) bool {
	return !entry.RemovedAt.IsZero() && !at.Before(entry.RemovedAt)
}

func (entry listing) cardAt(at time.Time) Card {
	card := entry.Card
	for _, change := range entry.PriceChanges {
		if change.At.After(at) {
			break
		}
		card.PriceRub = change.PriceRub
	}
	return card
}

func (source *Source) search(request pageRequest) (Page, bool) {
	source.mu.RLock()
	defer source.mu.RUnlock()

	if _, fails := source.pageErrors[request]; fails {
		return Page{}, false
	}
	ids := source.searches[request.Query]
	page := Page{Listings: []Card{}}
	if request.Page-1 > len(ids)/source.pageSize {
		return page, true
	}
	skip := (request.Page - 1) * source.pageSize
	for _, id := range ids {
		entry := source.listings[id]
		if entry.PublishedAt.After(source.now) || entry.removed(source.now) {
			continue
		}
		if skip > 0 {
			skip--
			continue
		}
		if len(page.Listings) == source.pageSize {
			next := request.Page + 1
			page.NextPage = &next
			break
		}
		page.Listings = append(page.Listings, entry.cardAt(source.now))
	}
	return page, true
}

type cardState uint8

const (
	cardAvailable cardState = iota
	cardNotFound
	cardRemoved
	cardTimeout
)

func (source *Source) card(id string) (Card, cardState) {
	source.mu.RLock()
	defer source.mu.RUnlock()

	entry, exists := source.listings[id]
	switch {
	case !exists || entry.PublishedAt.After(source.now):
		return Card{}, cardNotFound
	case entry.removed(source.now):
		return Card{}, cardRemoved
	case source.now.Before(entry.TimeoutUntil):
		return Card{}, cardTimeout
	default:
		return entry.cardAt(source.now), cardAvailable
	}
}

func (source *Source) advance(at time.Time) bool {
	source.mu.Lock()
	defer source.mu.Unlock()

	if at.IsZero() || at.Before(source.now) {
		return false
	}
	source.now = at
	return true
}

func (source *Source) clearPageError(request pageRequest) {
	source.mu.Lock()
	defer source.mu.Unlock()
	delete(source.pageErrors, request)
}
