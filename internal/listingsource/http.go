package listingsource

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

const simulatedTimeout = 2 * time.Second

func (source *Source) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /search", source.serveSearch)
	mux.HandleFunc("GET /listings/{id}", source.serveCard)
	mux.HandleFunc("PUT /scenario/time", source.serveAdvance)
	mux.HandleFunc("DELETE /scenario/page-error", source.serveClearPageError)
	return mux
}

func readPageRequest(w http.ResponseWriter, r *http.Request) (pageRequest, bool) {
	params := r.URL.Query()
	query := normalizeQuery(params.Get("query"))
	page, err := strconv.Atoi(params.Get("page"))
	if query == "" || err != nil || page < 1 {
		writeError(w, http.StatusBadRequest, "invalid_search_page")
		return pageRequest{}, false
	}
	return pageRequest{Query: query, Page: page}, true
}

func (source *Source) serveSearch(w http.ResponseWriter, r *http.Request) {
	request, ok := readPageRequest(w, r)
	if !ok {
		return
	}
	page, ok := source.search(request)
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "page_unavailable")
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (source *Source) serveCard(w http.ResponseWriter, r *http.Request) {
	card, state := source.card(r.PathValue("id"))
	switch state {
	case cardAvailable:
		writeJSON(w, http.StatusOK, card)
	case cardNotFound:
		writeError(w, http.StatusNotFound, "listing_not_found")
	case cardRemoved:
		writeError(w, http.StatusGone, "listing_removed")
	case cardTimeout:
		// Let clients with shorter deadlines experience an actual request timeout.
		timer := time.NewTimer(simulatedTimeout)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
		case <-timer.C:
			writeError(w, http.StatusGatewayTimeout, "listing_timeout")
		}
	}
}

func (source *Source) serveAdvance(w http.ResponseWriter, r *http.Request) {
	var change struct {
		At time.Time `json:"at"`
	}
	if err := decodeJSON(http.MaxBytesReader(w, r.Body, 1024), &change); err != nil || !source.advance(change.At) {
		writeError(w, http.StatusBadRequest, "invalid_scenario_time")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (source *Source) serveClearPageError(w http.ResponseWriter, r *http.Request) {
	request, ok := readPageRequest(w, r)
	if !ok {
		return
	}
	source.clearPageError(request)
	w.WriteHeader(http.StatusNoContent)
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, struct {
		Error string `json:"error"`
	}{Error: code})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// All response values have a fixed JSON shape. The client can retry a broken connection.
	_ = json.NewEncoder(w).Encode(value)
}
