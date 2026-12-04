package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	cases := map[string]struct {
		e  Event
		ok bool
	}{
		"valid":      {Event{TenantID: "cafe", Text: "great coffee"}, true},
		"no tenant":  {Event{Text: "great coffee"}, false},
		"empty text": {Event{TenantID: "cafe", Text: "   "}, false},
		"too long":   {Event{TenantID: "cafe", Text: strings.Repeat("a", maxTextLen+1)}, false},
	}
	for name, c := range cases {
		if err := c.e.Validate(); (err == nil) != c.ok {
			t.Errorf("%s: got err=%v, want ok=%v", name, err, c.ok)
		}
	}
}

func TestWithIDIsDeterministic(t *testing.T) {
	a := Event{TenantID: "cafe", Source: "app", Text: "slow service"}.WithID()
	b := Event{TenantID: "cafe", Source: "app", Text: "slow service"}.WithID()
	c := Event{TenantID: "hotel", Source: "app", Text: "slow service"}.WithID()
	if a.EventID != b.EventID {
		t.Fatal("same review must get the same id so duplicates can be dropped")
	}
	if a.EventID == c.EventID {
		t.Fatal("different tenants must not share ids")
	}
}

func TestKeyIsTenantAndValueRoundTrips(t *testing.T) {
	e := Event{TenantID: "hotel", Text: "clean room"}.WithID()
	if string(e.Key()) != "hotel" {
		t.Fatalf("key = %q", e.Key())
	}
	raw, err := e.Value()
	if err != nil {
		t.Fatal(err)
	}
	var back Event
	if err := json.Unmarshal(raw, &back); err != nil || back.EventID != e.EventID {
		t.Fatalf("round trip failed: %v", err)
	}
}
