package main

import "testing"

func TestParseRerequest(t *testing.T) {
	cases := []struct {
		name   string
		input  RerequestMessageInput
		sender string
		ok     bool
	}{
		{"group with sender", RerequestMessageInput{ChatJID: "1203630@g.us", MessageID: "A1", SenderJID: "111@lid"}, "111@lid", true},
		{"group without sender", RerequestMessageInput{ChatJID: "1203630@g.us", MessageID: "A1"}, "", false},
		{"direct defaults sender to chat", RerequestMessageInput{ChatJID: "111@lid", MessageID: "A1"}, "111@lid", true},
		{"missing id", RerequestMessageInput{ChatJID: "111@lid"}, "", false},
		{"missing chat", RerequestMessageInput{MessageID: "A1"}, "", false},
	}
	for _, tc := range cases {
		_, sender, err := parseRerequest(tc.input)
		if (err == nil) != tc.ok {
			t.Errorf("%s: err = %v, want ok=%v", tc.name, err, tc.ok)
			continue
		}
		if tc.ok && sender.String() != tc.sender {
			t.Errorf("%s: sender = %s, want %s", tc.name, sender, tc.sender)
		}
	}
}

func TestHasMessage(t *testing.T) {
	s := newTestStore(t)
	ctx := t.Context()
	if s.HasMessage(ctx, "m1") {
		t.Fatal("empty store reports message")
	}
	msg := &Message{ID: "m1", ChatJID: "1@lid", CanonicalJID: "1@lid", SenderJID: "1@lid", Type: "text"}
	if err := s.StoreMessage(ctx, msg); err != nil {
		t.Fatalf("store: %v", err)
	}
	if !s.HasMessage(ctx, "m1") {
		t.Fatal("stored message not found")
	}
}
