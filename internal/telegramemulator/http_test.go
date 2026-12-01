package telegramemulator

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type result[T any] struct {
	OK    bool `json:"ok"`
	Value T    `json:"result"`
}

func call(t *testing.T, handler http.Handler, method, path, body string, status int, target any) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if resp.Code != status {
		t.Fatalf("%s %s: got status %d, want %d: %s", method, path, resp.Code, status, resp.Body)
	}
	if target != nil {
		if err := json.NewDecoder(resp.Body).Decode(target); err != nil {
			t.Fatal(err)
		}
	}
}

func TestUpdatesAndAcceptedMessage(t *testing.T) {
	handler := NewHandler()

	call(t, handler, "POST", "/scenario/updates", `{"user_id":101,"first_name":"Анна","text":"/start"}`, 201, nil)
	call(t, handler, "POST", "/scenario/updates", `{"user_id":202,"first_name":"Борис","text":"/list"}`, 201, nil)

	pollPath := "/botlocal/getUpdates"
	var updates result[[]update]
	call(t, handler, "POST", pollPath, `{"limit":1}`, 200, &updates)
	if !updates.OK || len(updates.Value) != 1 {
		t.Fatalf("first page: %+v", updates)
	}
	anna := updates.Value[0]
	if anna.ID != 1 || anna.Message.From.ID != 101 || anna.Message.Chat.ID != 101 || anna.Message.Text != "/start" {
		t.Fatalf("Anna's command: %+v", anna)
	}

	call(t, handler, "POST", pollPath, `{}`, 200, &updates)
	if len(updates.Value) != 2 || updates.Value[0] != anna {
		t.Fatalf("unconfirmed update was not returned again: %+v", updates)
	}
	call(t, handler, "POST", pollPath, `{"offset":2}`, 200, &updates)
	if len(updates.Value) != 1 {
		t.Fatalf("updates after confirming Anna's command: %+v", updates)
	}
	boris := updates.Value[0]
	if boris.ID != 2 || boris.Message.From.ID != 202 || boris.Message.Chat.ID != 202 || boris.Message.Text != "/list" {
		t.Fatalf("Boris's command: %+v", boris)
	}
	call(t, handler, "POST", pollPath, `{"offset":3}`, 200, &updates)
	if updates.Value == nil || len(updates.Value) != 0 {
		t.Fatalf("expected an empty array after confirmation: %+v", updates)
	}

	started := time.Now()
	var sent result[message]
	call(t, handler, "POST", "/botlocal/sendMessage", `{"chat_id":101,"text":"Слежу"}`, 200, &sent)
	var journal []receivedMessage
	call(t, handler, "GET", "/scenario/messages", "", 200, &journal)
	if !sent.OK || len(journal) != 1 {
		t.Fatalf("sent: %+v, journal: %+v", sent, journal)
	}
	entry := journal[0]
	if entry.MessageID != sent.Value.ID || entry.ChatID != 101 || entry.Text != "Слежу" ||
		entry.AcceptedAt.Before(started) || entry.AcceptedAt.After(time.Now()) || sent.Value.Date != entry.AcceptedAt.Unix() {
		t.Fatalf("unexpected journal entry: %+v, bot response: %+v", entry, sent)
	}
}

func TestLongPollReceivesAnUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler := NewHandler()
		poll := httptest.NewRequest("POST", "/botlocal/getUpdates", strings.NewReader(`{"timeout":10}`))
		response := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			handler.ServeHTTP(response, poll)
			close(done)
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("poll completed before a command or timeout")
		default:
		}

		start := time.Now()
		call(t, handler, "POST", "/scenario/updates", `{"user_id":101,"text":"/start"}`, 201, nil)
		<-done
		var updates result[[]update]
		if err := json.NewDecoder(response.Body).Decode(&updates); err != nil {
			t.Fatal(err)
		}
		if response.Code != 200 || !updates.OK || len(updates.Value) != 1 || !time.Now().Equal(start) {
			t.Fatalf("poll did not wake on the command: status=%d, updates=%+v", response.Code, updates)
		}

		start = time.Now()
		call(t, handler, "POST", "/botlocal/getUpdates", `{"offset":2,"timeout":1}`, 200, &updates)
		if !updates.OK || len(updates.Value) != 0 || time.Since(start) != time.Second {
			t.Fatalf("expected empty updates after the timeout: %+v", updates)
		}
	})
}

type hijackingRecorder struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (r hijackingRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return r.conn, nil, nil
}

func TestLostResponseLeavesJournalEntry(t *testing.T) {
	handler := NewHandler()
	call(t, handler, "PUT", "/scenario/chats/101", `{"drop_next_response":true}`, 204, nil)

	path := "/botlocal/sendMessage"
	body := `{"chat_id":101,"text":"Новая цена"}`
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	if err := clientConn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	response := hijackingRecorder{ResponseRecorder: httptest.NewRecorder(), conn: serverConn}
	handler.ServeHTTP(response, httptest.NewRequest("POST", path, strings.NewReader(body)))
	if response.Body.Len() != 0 || len(response.Header()) != 0 {
		t.Fatalf("expected no HTTP response, got %s", response.Body)
	}
	_, err := clientConn.Read(make([]byte, 1))
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after acceptance, got %v", err)
	}
	var journal []receivedMessage
	call(t, handler, "GET", "/scenario/messages", "", 200, &journal)
	if len(journal) != 1 || journal[0].ChatID != 101 || journal[0].Text != "Новая цена" || journal[0].AcceptedAt.IsZero() {
		t.Fatalf("expected an accepted message after EOF: %+v", journal)
	}
	first := journal[0]

	var sent result[message]
	call(t, handler, "POST", path, body, 200, &sent)
	call(t, handler, "GET", "/scenario/messages", "", 200, &journal)
	var count struct {
		Accepted int `json:"accepted"`
	}
	call(t, handler, "GET", "/scenario/count", "", 200, &count)
	if !sent.OK || count.Accepted != 2 || len(journal) != 2 || journal[0] != first ||
		journal[1].MessageID <= first.MessageID || journal[1].MessageID != sent.Value.ID ||
		journal[1].ChatID != first.ChatID || journal[1].Text != first.Text {
		t.Fatalf("expected two accepted attempts: count=%+v, journal=%+v, sent=%+v", count, journal, sent)
	}
}

func TestDelayedChatDoesNotBlockAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler := NewHandler()
		call(t, handler, "PUT", "/scenario/chats/101", `{"delay_ms":500}`, 204, nil)

		path := "/botlocal/sendMessage"
		anna := httptest.NewRequest("POST", path, strings.NewReader(`{"chat_id":101,"text":"Анне"}`))
		response := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			handler.ServeHTTP(response, anna)
			close(done)
		}()
		synctest.Wait()

		call(t, handler, "POST", path, `{"chat_id":202,"text":"Борису"}`, 200, nil)
		var journal []receivedMessage
		call(t, handler, "GET", "/scenario/messages", "", 200, &journal)
		if len(journal) != 1 || journal[0].ChatID != 202 {
			t.Fatalf("only Boris's message should have been accepted during the delay: %+v", journal)
		}

		<-done
		call(t, handler, "GET", "/scenario/messages", "", 200, &journal)
		if response.Code != 200 || len(journal) != 2 || journal[1].ChatID != 101 ||
			journal[1].AcceptedAt.Sub(journal[0].AcceptedAt) != 500*time.Millisecond {
			t.Fatalf("expected Anna's message to be accepted after Boris's: status=%d, journal=%+v", response.Code, journal)
		}
	})
}
