package telegramemulator

import (
	"context"
	"slices"
	"sort"
	"sync"
	"time"
)

type user struct {
	ID        int64  `json:"id"`
	FirstName string `json:"first_name"`
	IsBot     bool   `json:"is_bot"`
}

type chat struct {
	ID   int64  `json:"id"`
	Type string `json:"type"`
}

type message struct {
	ID   int64  `json:"message_id"`
	From user   `json:"from"`
	Chat chat   `json:"chat"`
	Date int64  `json:"date"`
	Text string `json:"text"`
}

type update struct {
	ID      int64   `json:"update_id"`
	Message message `json:"message"`
}

type receivedMessage struct {
	MessageID  int64     `json:"message_id"`
	ChatID     int64     `json:"chat_id"`
	Text       string    `json:"text"`
	AcceptedAt time.Time `json:"accepted_at"`
}

type chatFault struct {
	DelayMS          int64 `json:"delay_ms"`
	DropNextResponse bool  `json:"drop_next_response"`
}

type emulator struct {
	mu            sync.Mutex
	lastUpdateID  int64
	lastMessageID int64
	updates       []update
	updatesReady  chan struct{}
	journal       []receivedMessage
	faults        map[int64]chatFault
}

func (e *emulator) addUpdate(sender user, text string) update {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.lastUpdateID++
	e.lastMessageID++
	entry := update{
		ID: e.lastUpdateID,
		Message: message{
			ID:   e.lastMessageID,
			From: sender,
			Chat: chat{ID: sender.ID, Type: "private"},
			Date: time.Now().Unix(),
			Text: text,
		},
	}
	e.updates = append(e.updates, entry)
	close(e.updatesReady)
	e.updatesReady = make(chan struct{})
	return entry
}

func (e *emulator) pendingUpdates(offset int64, limit int) ([]update, <-chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()

	confirmed := sort.Search(len(e.updates), func(i int) bool {
		return e.updates[i].ID >= offset
	})
	clear(e.updates[:confirmed])
	e.updates = e.updates[confirmed:]
	return slices.Clone(e.updates[:min(limit, len(e.updates))]), e.updatesReady
}

func (e *emulator) setFault(chatID int64, fault chatFault) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if fault == (chatFault{}) {
		delete(e.faults, chatID)
		return
	}
	e.faults[chatID] = fault
}

func (e *emulator) delay(chatID int64) time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return time.Duration(e.faults[chatID].DelayMS) * time.Millisecond
}

func (e *emulator) accept(ctx context.Context, chatID int64, text string) (message, bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return message{}, false, err
	}

	e.lastMessageID++
	now := time.Now().UTC()
	e.journal = append(e.journal, receivedMessage{
		MessageID:  e.lastMessageID,
		ChatID:     chatID,
		Text:       text,
		AcceptedAt: now,
	})
	fault := e.faults[chatID]
	dropResponse := fault.DropNextResponse
	if dropResponse {
		fault.DropNextResponse = false
		if fault == (chatFault{}) {
			delete(e.faults, chatID)
		} else {
			e.faults[chatID] = fault
		}
	}
	return message{
		ID:   e.lastMessageID,
		From: user{ID: 1, FirstName: "Local bot", IsBot: true},
		Chat: chat{ID: chatID, Type: "private"},
		Date: now.Unix(),
		Text: text,
	}, dropResponse, nil
}

func (e *emulator) messages() []receivedMessage {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.journal)
}

func (e *emulator) acceptedCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.journal)
}
