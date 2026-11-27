package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

func newPlainEdit(target, text string) *waE2E.Message {
	return &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		Key:           &waCommon.MessageKey{ID: proto.String(target)},
		EditedMessage: &waE2E.Message{Conversation: proto.String(text)},
	}}
}

func secretEdit(target string) *waE2E.Message {
	return &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
		TargetMessageKey: &waCommon.MessageKey{ID: proto.String(target)},
		SecretEncType:    waE2E.SecretEncryptedMessage_MESSAGE_EDIT.Enum(),
	}}
}

// An edit must surface its new text, not an empty protocol/other row.
func TestExtractContentEdit(t *testing.T) {
	content, msgType := extractContent(newPlainEdit("orig", "fixed text"))
	if content != "fixed text" || msgType != "edit" {
		t.Errorf("plain edit = (%q, %q), want (\"fixed text\", \"edit\")", content, msgType)
	}
	if _, msgType := extractContent(secretEdit("orig")); msgType != "edit" {
		t.Errorf("encrypted edit type = %q, want \"edit\"", msgType)
	}
}

func storeText(t *testing.T, s *MessageStore, id, text string) {
	t.Helper()
	msg := &Message{ID: id, ChatJID: "1@lid", CanonicalJID: "1@lid", SenderJID: "1@lid",
		Timestamp: time.Unix(1700000000, 0), Content: text, Type: "text"}
	if err := s.StoreMessage(context.Background(), msg); err != nil {
		t.Fatalf("store: %v", err)
	}
}

func contentOf(t *testing.T, s *MessageStore, id string) string {
	t.Helper()
	var content string
	if err := s.db.QueryRow(`SELECT content FROM messages WHERE id = ?`, id).Scan(&content); err != nil {
		t.Fatalf("content of %s: %v", id, err)
	}
	return content
}

// Plain and encrypted edits must both rewrite the message they target.
func TestApplyEdit(t *testing.T) {
	ctx := context.Background()
	decrypted := &waE2E.Message{Conversation: proto.String("decrypted text")}
	decrypt := func(context.Context, *events.Message) (*waE2E.Message, error) { return decrypted, nil }
	wrapped := func(context.Context, *events.Message) (*waE2E.Message, error) {
		return newPlainEdit("orig", "wrapped text"), nil
	}
	broken := func(context.Context, *events.Message) (*waE2E.Message, error) {
		return nil, errors.New("no secret")
	}

	cases := []struct {
		name    string
		msg     *waE2E.Message
		decrypt secretDecrypter
		want    string
		wantErr bool
	}{
		{"plain", newPlainEdit("orig", "plain text"), broken, "plain text", false},
		{"encrypted bare body", secretEdit("orig"), decrypt, "decrypted text", false},
		{"encrypted wrapped edit", secretEdit("orig"), wrapped, "wrapped text", false},
		{"decrypt failure keeps original", secretEdit("orig"), broken, "original", true},
		{"not an edit", &waE2E.Message{Conversation: proto.String("hi")}, broken, "original", false},
	}
	for _, tc := range cases {
		s := newTestStore(t)
		storeText(t, s, "orig", "original")
		evt := &events.Message{Info: types.MessageInfo{ID: "edit1"}, Message: tc.msg}
		row := &Message{ID: "edit1", Type: "other"}
		found, err := applyEdit(ctx, s, tc.decrypt, evt, row)
		if (err != nil) != tc.wantErr {
			t.Errorf("%s: err = %v, wantErr %v", tc.name, err, tc.wantErr)
		}
		if got := contentOf(t, s, "orig"); got != tc.want {
			t.Errorf("%s: target content = %q, want %q", tc.name, got, tc.want)
		}
		if edited := tc.want != "original"; edited && (!found || row.Type != "edit" || row.Content != tc.want) {
			t.Errorf("%s: found=%v row=(%q, %q)", tc.name, found, row.Content, row.Type)
		}
	}
}

// An edit whose target was never stored must not fail.
func TestApplyEditMissingTarget(t *testing.T) {
	s := newTestStore(t)
	evt := &events.Message{Info: types.MessageInfo{ID: "edit1"}, Message: newPlainEdit("gone", "text")}
	found, err := applyEdit(context.Background(), s, nil, evt, &Message{ID: "edit1"})
	if err != nil || found {
		t.Errorf("found=%v err=%v, want false, nil", found, err)
	}
}
