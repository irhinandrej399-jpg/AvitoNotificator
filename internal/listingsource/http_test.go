package listingsource_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/irhinandrej399-jpg/AvitoNotificator/internal/listingsource"
)

func loadDefaultScenario(t *testing.T) http.Handler {
	t.Helper()
	file, err := os.Open("../../scenarios/listing-source.json")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	source, err := listingsource.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	return source.Handler()
}

func request(t *testing.T, handler http.Handler, method, path, body string, status int) string {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(method, path, strings.NewReader(body)))
	if response.Code != status {
		t.Fatalf("%s %s: got %d, want %d, body %s", method, path, response.Code, status, response.Body)
	}
	return response.Body.String()
}

func decode[T any](t *testing.T, body string) T {
	t.Helper()
	var result T
	if err := json.Unmarshal([]byte(body), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func checkPage(t *testing.T, body string, next int, ids ...string) listingsource.Page {
	t.Helper()
	page := decode[listingsource.Page](t, body)
	gotIDs := make([]string, 0, len(page.Listings))
	for _, entry := range page.Listings {
		gotIDs = append(gotIDs, entry.ID)
	}
	if page.Listings == nil || !slices.Equal(gotIDs, ids) {
		t.Fatalf("got listings %v, want %v", gotIDs, ids)
	}
	if (next == 0 && page.NextPage != nil) || (next != 0 && (page.NextPage == nil || *page.NextPage != next)) {
		t.Fatalf("want next page %d (0 for null), got %s", next, body)
	}
	return page
}

func checkPrice(t *testing.T, entry listingsource.Card, want int64) {
	t.Helper()
	if entry.PriceRub == nil || *entry.PriceRub != want {
		t.Fatalf("listing %s: want price %d, got %+v", entry.ID, want, entry)
	}
}

func advance(t *testing.T, handler http.Handler, hhmm string) {
	t.Helper()
	request(t, handler, http.MethodPut, "/scenario/time", `{"at":"2026-12-01T`+hhmm+`:00Z"}`, http.StatusNoContent)
}

func TestScenarioReplayAndPageRecovery(t *testing.T) {
	run := func() []string {
		handler := loadDefaultScenario(t)
		const (
			first  = "/search?query=IPHONE++13&page=1"
			second = "/search?query=iphone+13&page=2"
			third  = "/search?query=iphone+13&page=3"
			pro    = "/search?query=iphone+13+pro&page=1"
		)
		initialPage1 := request(t, handler, http.MethodGet, first, "", http.StatusOK)
		initialPage2 := request(t, handler, http.MethodGet, second, "", http.StatusOK)
		checkPage(t, initialPage1, 2, "101", "102")
		page2 := checkPage(t, initialPage2, 3, "42", "43")
		if page2.Listings[1].PriceRub != nil || !strings.Contains(initialPage2, `"price_rub":null`) {
			t.Fatalf("want negotiation price on listing 43, got %s", initialPage2)
		}
		fault := request(t, handler, http.MethodGet, third, "", http.StatusServiceUnavailable)
		if got := decode[map[string]string](t, fault)["error"]; got != "page_unavailable" {
			t.Fatalf("want page_unavailable, got %q", got)
		}
		otherSearch := request(t, handler, http.MethodGet, pro, "", http.StatusOK)
		shared := checkPage(t, otherSearch, 0, "42").Listings[0]
		if shared.URL != page2.Listings[0].URL || !shared.PublishedAt.Equal(page2.Listings[0].PublishedAt) {
			t.Fatal("listing 42 has different publication data across searches")
		}

		request(t, handler, http.MethodDelete, "/scenario/page-error?query=IPHONE++13&page=3", "", http.StatusNoContent)
		if request(t, handler, http.MethodGet, first, "", http.StatusOK) != initialPage1 ||
			request(t, handler, http.MethodGet, second, "", http.StatusOK) != initialPage2 {
			t.Fatal("the first two pages changed on retry")
		}
		recovered := request(t, handler, http.MethodGet, third, "", http.StatusOK)
		page3 := checkPage(t, recovered, 0, "44")
		if !page3.Listings[0].PublishedAt.Equal(page2.Listings[1].PublishedAt) {
			t.Fatal("listings 43 and 44 must share publication time across pages")
		}
		checkPage(t, request(t, handler, http.MethodGet, "/search?query=iphone+13&page=4", "", http.StatusOK), 0)
		checkPage(t, request(t, handler, http.MethodGet, "/search?query=missing&page=1", "", http.StatusOK), 0)

		transcript := []string{initialPage1, initialPage2, fault, otherSearch, recovered}
		for _, step := range []struct {
			time  string
			price int64
		}{
			{"12:00", 32000},
			{"12:15", 28000},
			{"12:30", 28000},
			{"12:45", 31000},
		} {
			advance(t, handler, step.time)
			card := request(t, handler, http.MethodGet, "/listings/42", "", http.StatusOK)
			regular := request(t, handler, http.MethodGet, second, "", http.StatusOK)
			alternate := request(t, handler, http.MethodGet, pro, "", http.StatusOK)
			checkPrice(t, decode[listingsource.Card](t, card), step.price)
			checkPrice(t, checkPage(t, regular, 3, "42", "43").Listings[0], step.price)
			checkPrice(t, checkPage(t, alternate, 0, "42").Listings[0], step.price)
			transcript = append(transcript, card, regular, alternate)
		}
		checkPrice(t, decode[listingsource.Card](t, request(t, handler, http.MethodGet, "/listings/43", "", http.StatusOK)), 30000)
		request(t, handler, http.MethodPut, "/scenario/time", `{"at":"2026-12-01T12:15:00Z"}`, http.StatusBadRequest)
		return transcript
	}

	if first, second := run(), run(); !slices.Equal(first, second) {
		t.Fatal("two fresh runs of the scenario returned different pages or prices")
	}
}

func TestCardTimeoutRecoveryAndRemoval(t *testing.T) {
	handler := loadDefaultScenario(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequestWithContext(ctx, http.MethodGet, "/listings/50", nil))
	if ctx.Err() != context.DeadlineExceeded || response.Body.Len() != 0 {
		t.Fatal("the timed-out request should wait for the deadline without a response")
	}
	timeout := request(t, handler, http.MethodGet, "/listings/50", "", http.StatusGatewayTimeout)
	if got := decode[map[string]string](t, timeout)["error"]; got != "listing_timeout" {
		t.Fatalf("want listing_timeout, got %q", got)
	}
	const mini = "/search?query=iphone+13+mini&page=1"
	checkPage(t, request(t, handler, http.MethodGet, mini, "", http.StatusOK), 0, "50", "51")
	advance(t, handler, "12:15")
	request(t, handler, http.MethodGet, "/listings/50", "", http.StatusOK)
	request(t, handler, http.MethodGet, "/listings/51", "", http.StatusOK)
	advance(t, handler, "12:30")
	removed := request(t, handler, http.MethodGet, "/listings/51", "", http.StatusGone)
	if got := decode[map[string]string](t, removed)["error"]; got != "listing_removed" {
		t.Fatalf("want listing_removed, got %q", got)
	}
	checkPage(t, request(t, handler, http.MethodGet, mini, "", http.StatusOK), 0, "50")
	request(t, handler, http.MethodGet, "/listings/unknown", "", http.StatusNotFound)
}
