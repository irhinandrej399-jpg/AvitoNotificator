package telegramemulator

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"
)

func NewHandler() http.Handler {
	e := &emulator{
		updatesReady: make(chan struct{}),
		journal:      make([]receivedMessage, 0),
		faults:       make(map[int64]chatFault),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /botlocal/getUpdates", e.getUpdates)
	mux.HandleFunc("POST /botlocal/sendMessage", e.sendMessage)
	mux.HandleFunc("POST /scenario/updates", e.injectUpdate)
	mux.HandleFunc("PUT /scenario/chats/{id}", e.configureChat)
	mux.HandleFunc("GET /scenario/messages", e.getJournal)
	mux.HandleFunc("GET /scenario/count", e.getCount)
	return mux
}

func (e *emulator) getUpdates(w http.ResponseWriter, r *http.Request) {
	request := struct {
		Offset  int64 `json:"offset"`
		Limit   int   `json:"limit"`
		Timeout int   `json:"timeout"`
	}{Limit: 100}
	if !readJSON(w, r, &request) {
		return
	}
	if request.Offset < 0 || request.Limit < 1 || request.Limit > 100 || request.Timeout < 0 || request.Timeout > 60 {
		writeError(w, http.StatusBadRequest, "invalid getUpdates parameters")
		return
	}

	timer := time.NewTimer(time.Duration(request.Timeout) * time.Second)
	defer timer.Stop()
	for {
		updates, ready := e.pendingUpdates(request.Offset, request.Limit)
		if len(updates) > 0 {
			writeResult(w, updates)
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-timer.C:
			writeResult(w, []update{})
			return
		case <-ready:
		}
	}
}

func (e *emulator) sendMessage(w http.ResponseWriter, r *http.Request) {
	var request struct {
		ChatID int64  `json:"chat_id"`
		Text   string `json:"text"`
	}
	if !readJSON(w, r, &request) {
		return
	}
	if request.ChatID <= 0 || !validText(request.Text) {
		writeError(w, http.StatusBadRequest, "positive chat_id and text of 1–4096 characters required")
		return
	}
	if delay := e.delay(request.ChatID); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return
		case <-timer.C:
		}
	}

	sent, dropResponse, err := e.accept(r.Context(), request.ChatID, request.Text)
	if err != nil {
		return
	}
	if !dropResponse {
		writeResult(w, sent)
		return
	}
	// The message has already been accepted. Close the connection before writing an HTTP response.
	conn, _, err := http.NewResponseController(w).Hijack()
	if err != nil {
		writeError(w, http.StatusBadGateway, "response lost after acceptance")
		return
	}
	_ = conn.Close()
}

func (e *emulator) injectUpdate(w http.ResponseWriter, r *http.Request) {
	var request struct {
		UserID    int64  `json:"user_id"`
		FirstName string `json:"first_name"`
		Text      string `json:"text"`
	}
	if !readJSON(w, r, &request) {
		return
	}
	if request.UserID <= 0 || !validText(request.Text) {
		writeError(w, http.StatusBadRequest, "positive user_id and text of 1–4096 characters required")
		return
	}
	if request.FirstName == "" {
		request.FirstName = "User " + strconv.FormatInt(request.UserID, 10)
	}
	sender := user{ID: request.UserID, FirstName: request.FirstName}
	writeJSON(w, http.StatusCreated, e.addUpdate(sender, request.Text))
}

func (e *emulator) configureChat(w http.ResponseWriter, r *http.Request) {
	chatID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || chatID <= 0 {
		writeError(w, http.StatusBadRequest, "positive chat ID required")
		return
	}
	var fault chatFault
	if !readJSON(w, r, &fault) {
		return
	}
	if fault.DelayMS < 0 || fault.DelayMS > 60_000 {
		writeError(w, http.StatusBadRequest, "delay_ms must be between 0 and 60000")
		return
	}
	e.setFault(chatID, fault)
	w.WriteHeader(http.StatusNoContent)
}

func (e *emulator) getJournal(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, e.messages())
}

func (e *emulator) getCount(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, struct {
		Accepted int `json:"accepted"`
	}{Accepted: e.acceptedCount()})
}

func validText(text string) bool {
	return text != "" && utf8.RuneCountInString(text) <= 4096
}

func readJSON[T any](w http.ResponseWriter, r *http.Request, target *T) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&target); err != nil || target == nil || decoder.Decode(new(any)) != io.EOF {
		writeError(w, http.StatusBadRequest, "expected a JSON object with supported parameters")
		return false
	}
	return true
}

func writeResult(w http.ResponseWriter, result any) {
	writeJSON(w, http.StatusOK, struct {
		OK     bool `json:"ok"`
		Result any  `json:"result"`
	}{OK: true, Result: result})
}

func writeError(w http.ResponseWriter, status int, description string) {
	writeJSON(w, status, struct {
		OK          bool   `json:"ok"`
		ErrorCode   int    `json:"error_code"`
		Description string `json:"description"`
	}{ErrorCode: status, Description: description})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
