package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// Event is one customer review entering the pipeline.
type Event struct {
	EventID   string    `json:"event_id"`
	TenantID  string    `json:"tenant_id"`
	Source    string    `json:"source"`
	Text      string    `json:"text"`
	CreatedAt time.Time `json:"created_at"`
}

const maxTextLen = 5000

// Validate rejects events the consumer could not process, before they reach Kafka.
func (e Event) Validate() error {
	switch {
	case strings.TrimSpace(e.TenantID) == "":
		return errors.New("tenant_id is required")
	case strings.TrimSpace(e.Text) == "":
		return errors.New("text is required")
	case len(e.Text) > maxTextLen:
		return errors.New("text is too long")
	}
	return nil
}

// WithID fills a deterministic event_id when the source does not send one, so a
// re-sent review gets the same id and the consumer can drop the duplicate.
func (e Event) WithID() Event {
	if e.EventID == "" {
		sum := sha256.Sum256([]byte(e.TenantID + "|" + e.Source + "|" + e.Text))
		e.EventID = hex.EncodeToString(sum[:])[:24]
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	return e
}

// Key partitions by tenant: all events of a tenant land in the same partition, in order.
func (e Event) Key() []byte { return []byte(e.TenantID) }

func (e Event) Value() ([]byte, error) { return json.Marshal(e) }
