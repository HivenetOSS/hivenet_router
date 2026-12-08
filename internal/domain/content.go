// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain

import (
	"encoding/json"
	"fmt"
	"log/slog"
)

// Content is customer content in bytes: a request or response body, or a
// backend's error body (engines often echo the prompt there). It cannot be
// logged by mistake: every fmt verb, String, GoString and slog print
// "[redacted N bytes]". Bytes gives the real bytes, only where the content is
// forwarded (to an agent, a backend, a provider) or returned to the client.
//
// JSON is the wire format, never a log format: MarshalJSON writes the raw
// bytes (which must be valid JSON, as with json.RawMessage) and UnmarshalJSON
// keeps them, so a struct carrying Content still forwards as it did.
type Content struct{ b []byte }

// NewContent wraps b (not copied).
func NewContent(b []byte) Content { return Content{b: b} }

// Bytes is the content itself: for forwarding or answering the client only,
// never for a log line, an error message or a span.
func (c Content) Bytes() []byte { return c.b }

// Len is the content's size in bytes.
func (c Content) Len() int { return len(c.b) }

// String is the redacted form.
func (c Content) String() string { return redacted(len(c.b)) }

// GoString is the redacted form (%#v).
func (c Content) GoString() string { return redacted(len(c.b)) }

// Format prints the redacted form for every verb.
func (c Content) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(redacted(len(c.b)))) }

// LogValue is the redacted form for slog.
func (c Content) LogValue() slog.Value { return slog.StringValue(redacted(len(c.b))) }

// MarshalJSON writes the raw bytes (wire format); null when empty.
func (c Content) MarshalJSON() ([]byte, error) {
	if len(c.b) == 0 {
		return []byte("null"), nil
	}
	return c.b, nil
}

// UnmarshalJSON keeps a copy of the raw JSON value.
func (c *Content) UnmarshalJSON(data []byte) error {
	c.b = append([]byte(nil), data...)
	return nil
}

// Text is customer content as a string: a backend's or a provider's error
// message, which the client gets and logs must not. Like Content, every fmt
// verb, String, GoString and slog print "[redacted N bytes]"; Reveal gives the
// text, for the client only. JSON is the wire format: MarshalJSON and
// UnmarshalJSON read and write it as a JSON string.
type Text struct{ s string }

// NewText wraps s.
func NewText(s string) Text { return Text{s: s} }

// Reveal is the text itself: for the client's error body only.
func (t Text) Reveal() string { return t.s }

// Len is the text's size in bytes.
func (t Text) Len() int { return len(t.s) }

// String is the redacted form.
func (t Text) String() string { return redacted(len(t.s)) }

// GoString is the redacted form (%#v).
func (t Text) GoString() string { return redacted(len(t.s)) }

// Format prints the redacted form for every verb.
func (t Text) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(redacted(len(t.s)))) }

// LogValue is the redacted form for slog.
func (t Text) LogValue() slog.Value { return slog.StringValue(redacted(len(t.s))) }

// MarshalJSON writes the text as a JSON string (wire format).
func (t Text) MarshalJSON() ([]byte, error) { return json.Marshal(t.s) }

// UnmarshalJSON reads a JSON string.
func (t *Text) UnmarshalJSON(data []byte) error { return json.Unmarshal(data, &t.s) }

func redacted(n int) string { return fmt.Sprintf("[redacted %d bytes]", n) }

// redactedStruct is what a struct that carries customer content prints:
// its type name and nothing of its fields.
func redactedStruct(name string) string { return name + "{[redacted]}" }

// FormatRedacted is the Format method of a struct that carries customer
// content: every verb prints the type name and none of its fields. Packages
// outside domain use it for their own carriers.
func FormatRedacted(f fmt.State, name string) { _, _ = f.Write([]byte(redactedStruct(name))) }

// RedactedStruct is the String / GoString / slog form of a carrier struct.
func RedactedStruct(name string) string { return redactedStruct(name) }

// The structs below carry customer content in plain fields (decoded prompt
// messages, text parts, image and audio data): printed with fmt or slog, they
// show their type name only, so logging a whole request or response by
// mistake prints nothing of it. Their JSON is unchanged (the wire format).

func (ChatRequest) Format(f fmt.State, _ rune)           { FormatRedacted(f, "ChatRequest") }
func (ChatRequest) String() string                       { return redactedStruct("ChatRequest") }
func (ChatRequest) GoString() string                     { return redactedStruct("ChatRequest") }
func (ChatRequest) LogValue() slog.Value                 { return slog.StringValue(redactedStruct("ChatRequest")) }
func (ChatResponse) Format(f fmt.State, _ rune)          { FormatRedacted(f, "ChatResponse") }
func (ChatResponse) String() string                      { return redactedStruct("ChatResponse") }
func (ChatResponse) GoString() string                    { return redactedStruct("ChatResponse") }
func (ChatResponse) LogValue() slog.Value                { return slog.StringValue(redactedStruct("ChatResponse")) }
func (ChatCompletionMessage) Format(f fmt.State, _ rune) { FormatRedacted(f, "ChatCompletionMessage") }
func (ChatCompletionMessage) String() string             { return redactedStruct("ChatCompletionMessage") }
func (ChatCompletionMessage) GoString() string           { return redactedStruct("ChatCompletionMessage") }
func (ChatCompletionMessage) LogValue() slog.Value {
	return slog.StringValue(redactedStruct("ChatCompletionMessage"))
}
func (ContentPart) Format(f fmt.State, _ rune)    { FormatRedacted(f, "ContentPart") }
func (ContentPart) String() string                { return redactedStruct("ContentPart") }
func (ContentPart) GoString() string              { return redactedStruct("ContentPart") }
func (ContentPart) LogValue() slog.Value          { return slog.StringValue(redactedStruct("ContentPart")) }
func (Message) Format(f fmt.State, _ rune)        { FormatRedacted(f, "Message") }
func (Message) String() string                    { return redactedStruct("Message") }
func (Message) GoString() string                  { return redactedStruct("Message") }
func (Message) LogValue() slog.Value              { return slog.StringValue(redactedStruct("Message")) }
func (ImageSource) Format(f fmt.State, _ rune)    { FormatRedacted(f, "ImageSource") }
func (ImageSource) String() string                { return redactedStruct("ImageSource") }
func (ImageSource) GoString() string              { return redactedStruct("ImageSource") }
func (ImageSource) LogValue() slog.Value          { return slog.StringValue(redactedStruct("ImageSource")) }
func (ImageURLConfig) Format(f fmt.State, _ rune) { FormatRedacted(f, "ImageURLConfig") }
func (ImageURLConfig) String() string             { return redactedStruct("ImageURLConfig") }
func (ImageURLConfig) GoString() string           { return redactedStruct("ImageURLConfig") }
func (ImageURLConfig) LogValue() slog.Value {
	return slog.StringValue(redactedStruct("ImageURLConfig"))
}
func (InputAudioConfig) Format(f fmt.State, _ rune) { FormatRedacted(f, "InputAudioConfig") }
func (InputAudioConfig) String() string             { return redactedStruct("InputAudioConfig") }
func (InputAudioConfig) GoString() string           { return redactedStruct("InputAudioConfig") }
func (InputAudioConfig) LogValue() slog.Value {
	return slog.StringValue(redactedStruct("InputAudioConfig"))
}
