package connector

import (
	"encoding/json"
	"testing"

	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestReplyQuoteTextReadsTheQuoteForItsOwnTarget(t *testing.T) {
	target := &database.Message{MXID: id.EventID("$target")}
	relation := func(eventID id.EventID, quote string) *event.RelatesTo {
		return &event.RelatesTo{InReplyTo: &event.InReplyTo{
			EventID:     eventID,
			BeeperQuote: json.RawMessage(quote),
		}}
	}

	text, ok := replyQuoteText(relation("$target", `{"msgtype":"m.text","body":"where are you"}`), target)
	if !ok || text != "where are you" {
		t.Fatalf("got %q, %v; want the quoted text", text, ok)
	}

	for name, rel := range map[string]*event.RelatesTo{
		"no relation":    nil,
		"no reply":       {Type: event.RelReplace, EventID: "$target"},
		"no quote":       relation("$target", ``),
		"another event":  relation("$other", `{"msgtype":"m.text","body":"elsewhere"}`),
		"not a content":  relation("$target", `"just a string"`),
		"malformed JSON": relation("$target", `{"body":`),
	} {
		if text, ok := replyQuoteText(rel, target); ok {
			t.Errorf("%s: got %q, want no quote", name, text)
		}
	}
	if _, ok := replyQuoteText(relation("$target", `{"body":"x"}`), nil); ok {
		t.Error("no reply target: want no quote")
	}
	if _, ok := replyQuoteText(relation("", `{"body":"x"}`), &database.Message{}); ok {
		t.Error("a target with no Matrix event ID: want no quote")
	}
}
