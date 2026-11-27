package main

import (
	"context"
	"fmt"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/encoding/protojson"
)

// secretDecrypter decrypts a secret-encrypted message (whatsmeow.Client).
type secretDecrypter func(ctx context.Context, evt *events.Message) (*waE2E.Message, error)

// plainEdit returns the target ID and new body of an unencrypted edit.
func plainEdit(msg *waE2E.Message) (string, *waE2E.Message) {
	pm := msg.GetProtocolMessage()
	if pm.GetType() != waE2E.ProtocolMessage_MESSAGE_EDIT || pm.GetEditedMessage() == nil {
		return "", nil
	}
	return pm.GetKey().GetID(), pm.GetEditedMessage()
}

// isSecretEdit reports whether msg is an encrypted message edit.
func isSecretEdit(msg *waE2E.Message) bool {
	sec := msg.GetSecretEncryptedMessage()
	return sec != nil && sec.GetSecretEncType() == waE2E.SecretEncryptedMessage_MESSAGE_EDIT
}

// resolveEdit returns the target ID and new body if evt is an edit.
// A nil body with a nil error means evt is not an edit.
func resolveEdit(ctx context.Context, decrypt secretDecrypter, evt *events.Message) (string, *waE2E.Message, error) {
	if target, body := plainEdit(evt.Message); body != nil {
		return target, body, nil
	}
	if !isSecretEdit(evt.Message) {
		return "", nil, nil
	}
	dec, err := decrypt(ctx, evt)
	if err != nil {
		return "", nil, fmt.Errorf("decrypt edit %s: %w", evt.Info.ID, err)
	}
	// The payload is either a wrapped plain edit or the new body itself.
	if target, body := plainEdit(dec); body != nil {
		return target, body, nil
	}
	return evt.Message.GetSecretEncryptedMessage().GetTargetMessageKey().GetID(), dec, nil
}

// applyEdit rewrites the edited message and fills in the edit's own row.
func applyEdit(ctx context.Context, store *MessageStore, decrypt secretDecrypter, evt *events.Message, row *Message) (bool, error) {
	target, body, err := resolveEdit(ctx, decrypt, evt)
	if err != nil || body == nil {
		return false, err
	}
	content, _ := extractContent(body)
	row.Content, row.Type = content, "edit"
	if target == "" {
		return false, nil
	}
	return store.ApplyEdit(ctx, target, content)
}

// BackfillEdits replays every stored edit, oldest first, so edited
// messages show their latest text. Returns edits applied and failed.
func (c *Client) BackfillEdits(ctx context.Context) (applied, failed int, err error) {
	c.mu.Lock()
	wm := c.client
	c.mu.Unlock()
	if wm == nil || c.msgStore == nil {
		return 0, 0, fmt.Errorf("client not initialized")
	}

	rows, err := c.msgStore.StoredEdits(ctx)
	if err != nil {
		return 0, 0, err
	}
	for _, row := range rows {
		var msg waE2E.Message
		// Rows stored by older builds can carry fields the proto has dropped.
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal([]byte(row.RawProto), &msg); err != nil {
			failed++
			continue
		}
		// Only encrypted edits need the JIDs; history rows use sender "me".
		chat, _ := types.ParseJID(row.ChatJID)
		sender, _ := types.ParseJID(row.SenderJID)
		evt := &events.Message{
			Info: types.MessageInfo{
				MessageSource: types.MessageSource{Chat: chat, Sender: sender, IsFromMe: row.IsFromMe},
				ID:            row.ID,
			},
			Message: &msg,
		}
		if _, err := applyEdit(ctx, c.msgStore, wm.DecryptSecretEncryptedMessage, evt, row); err != nil {
			failed++
			continue
		}
		if row.Type != "edit" {
			continue
		}
		if err := c.msgStore.SetContent(ctx, row.ID, row.Content, row.Type); err != nil {
			return applied, failed, err
		}
		applied++
	}
	return applied, failed, nil
}
