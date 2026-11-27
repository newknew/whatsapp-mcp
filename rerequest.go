package main

import (
	"context"
	"fmt"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mau.fi/whatsmeow/types"
)

// rerequestWait is how long the tool waits for the phone's copy to land.
const rerequestWait = 20 * time.Second

// RerequestMessageInput identifies a message the bridge failed to receive
type RerequestMessageInput struct {
	ChatJID   string `json:"chat_jid"`             // required: chat the message was sent in
	MessageID string `json:"message_id"`           // required: WhatsApp message ID
	SenderJID string `json:"sender_jid,omitempty"` // required for groups: who sent it
}

// RerequestMessageOutput reports whether the phone's copy arrived
type RerequestMessageOutput struct {
	Success  bool   `json:"success"`
	Received bool   `json:"received"`
	Message  string `json:"message,omitempty"`
}

// parseRerequest validates the input and returns the chat and sender JIDs.
func parseRerequest(input RerequestMessageInput) (chat, sender types.JID, err error) {
	if input.ChatJID == "" || input.MessageID == "" {
		return chat, sender, fmt.Errorf("chat_jid and message_id are required")
	}
	if chat, err = types.ParseJID(input.ChatJID); err != nil {
		return chat, sender, fmt.Errorf("invalid chat_jid: %w", err)
	}
	if input.SenderJID == "" {
		if chat.Server == types.GroupServer {
			return chat, sender, fmt.Errorf("sender_jid is required for group messages")
		}
		return chat, chat, nil
	}
	if sender, err = types.ParseJID(input.SenderJID); err != nil {
		return chat, sender, fmt.Errorf("invalid sender_jid: %w", err)
	}
	return chat, sender, nil
}

// RerequestMessage asks the primary phone to resend a message the bridge
// could not decrypt. The copy arrives as a normal message event.
func (c *Client) RerequestMessage(ctx context.Context, chat, sender types.JID, id string) error {
	c.mu.Lock()
	wm := c.client
	c.mu.Unlock()
	if wm == nil || !wm.IsConnected() {
		return fmt.Errorf("not connected to WhatsApp")
	}
	_, err := wm.SendPeerMessage(ctx, wm.BuildUnavailableMessageRequest(chat, sender, id))
	return err
}

// RerequestMessageTool recovers a message that never reached the store
func RerequestMessageTool(ctx context.Context, req *mcp.CallToolRequest, input RerequestMessageInput) (*mcp.CallToolResult, RerequestMessageOutput, error) {
	chat, sender, err := parseRerequest(input)
	if err != nil {
		return nil, RerequestMessageOutput{Message: err.Error()}, nil
	}
	client, err := GetClient()
	if err != nil {
		return nil, RerequestMessageOutput{Message: err.Error()}, nil
	}
	store := client.GetMessageStore()
	if store == nil {
		return nil, RerequestMessageOutput{Message: "message store not initialized"}, nil
	}
	if err := client.RerequestMessage(ctx, chat, sender, input.MessageID); err != nil {
		return nil, RerequestMessageOutput{Message: err.Error()}, nil
	}

	deadline := time.Now().Add(rerequestWait)
	for time.Now().Before(deadline) {
		if store.HasMessage(ctx, input.MessageID) {
			return nil, RerequestMessageOutput{Success: true, Received: true, Message: "Message recovered from phone"}, nil
		}
		select {
		case <-ctx.Done():
			return nil, RerequestMessageOutput{Success: true, Message: "Request sent; cancelled before a reply"}, nil
		case <-time.After(500 * time.Millisecond):
		}
	}
	return nil, RerequestMessageOutput{Success: true, Message: "Request sent; the phone has not answered yet. The message is stored as soon as the phone comes online; check whatsapp_get_messages in a minute."}, nil
}
