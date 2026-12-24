// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
)

// Content is customer content in bytes: a request or response body, or a
// backend's error body (engines often echo the prompt there). It cannot be
// logged by mistake: every fmt verb, String, GoString, slog and JSON print
// "[redacted N bytes]". Bytes gives the real bytes, only where the content is
// forwarded (to an agent, a backend, a provider) or returned to the client.
//
// The bytes are held by a function: fmt calls no method on a value it
// reaches through an unexported field (a struct holding a Content in a
// lowercase field), nor under a verb that does not fit the value (%p, or %s
// of a struct printed by reflection), and then prints the fields
// themselves; a function prints as an address under every verb (a pointer
// would not: an ill-fitting verb prints what it points to).
//
// No wire format encodes a Content (the request and response bodies are
// forwarded with Bytes, their fields are json:"-"), so MarshalJSON redacts
// too. UnmarshalJSON keeps a copy of the raw JSON value, for the structs
// that decode part of a body (null is empty). A struct field of Content is
// never empty for omitempty: tag it omitzero (IsZero).
type Content struct{ get func() []byte }

// NewContent wraps b (not copied).
func NewContent(b []byte) Content { return Content{get: func() []byte { return b }} }

// ReadContent reads r to the end, as content: a body read from the network
// is a Content from the start, not a plain []byte local.
func ReadContent(r io.Reader) (Content, error) {
	b, err := io.ReadAll(r)
	return NewContent(b), err
}

// Bytes is the content itself: for forwarding or answering the client only,
// never for a log line, an error message or a span.
func (c Content) Bytes() []byte {
	if c.get == nil {
		return nil
	}
	return c.get()
}

// Len is the content's size in bytes.
func (c Content) Len() int { return len(c.Bytes()) }

// IsZero reports an empty content (for the omitzero JSON tag).
func (c Content) IsZero() bool { return c.Len() == 0 }

// String is the redacted form.
func (c Content) String() string { return redacted(c.Len()) }

// GoString is the redacted form (%#v).
func (c Content) GoString() string { return redacted(c.Len()) }

// Format prints the redacted form for every verb.
func (c Content) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(redacted(c.Len()))) }

// LogValue is the redacted form for slog.
func (c Content) LogValue() slog.Value { return slog.StringValue(redacted(c.Len())) }

// MarshalJSON fails: a Content is never encoded. A struct that is sent
// (to an engine, a provider, a client) keeps its Content out of the
// encoding (json:"-") and writes Bytes() itself. Encoding the redacted form
// instead would put "[redacted N bytes]" where the content should be, with
// no error: the engine would answer the placeholder and the client be
// billed for it. The error text holds no content.
func (c Content) MarshalJSON() ([]byte, error) {
	return nil, errors.New("domain: a Content is not encoded as JSON: write its Bytes")
}

// UnmarshalJSON keeps a copy of the raw JSON value; null is empty.
func (c *Content) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		*c = Content{}
		return nil
	}
	*c = NewContent(append([]byte(nil), data...))
	return nil
}

// Text is customer content as a string: a backend's or a provider's error
// message, which the client gets and logs must not. Like Content, every fmt
// verb, String, GoString and slog print "[redacted N bytes]", and the text
// is held by a function; Reveal gives the text, for the client only.
//
// JSON is Text's wire format: it is the message of the client's (and the
// agent's) error envelope, so MarshalJSON and UnmarshalJSON read and write
// the text itself, as a JSON string (null is empty). Tag a field omitzero,
// not omitempty, to leave an empty Text out.
type Text struct{ get func() string }

// NewText wraps s.
func NewText(s string) Text { return Text{get: func() string { return s }} }

// Reveal is the text itself: for the client's error body only.
func (t Text) Reveal() string {
	if t.get == nil {
		return ""
	}
	return t.get()
}

// Len is the text's size in bytes.
func (t Text) Len() int { return len(t.Reveal()) }

// IsZero reports an empty text (for the omitzero JSON tag).
func (t Text) IsZero() bool { return t.Len() == 0 }

// String is the redacted form.
func (t Text) String() string { return redacted(t.Len()) }

// GoString is the redacted form (%#v).
func (t Text) GoString() string { return redacted(t.Len()) }

// Format prints the redacted form for every verb.
func (t Text) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(redacted(t.Len()))) }

// LogValue is the redacted form for slog.
func (t Text) LogValue() slog.Value { return slog.StringValue(redacted(t.Len())) }

// MarshalJSON writes the text as a JSON string (wire format).
func (t Text) MarshalJSON() ([]byte, error) { return json.Marshal(t.Reveal()) }

// UnmarshalJSON reads a JSON string; null is empty.
func (t *Text) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	*t = NewText(s)
	return nil
}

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
