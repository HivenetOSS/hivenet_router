// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package guardfixture holds the ways around the content guards a review
// found, each marked with the finding it must produce:
// `want <checker> "<text in the finding>"`. TestContentGuard_Fixture runs
// the checkers on it.
package guardfixture

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"hivenet_router/internal/domain"
)

// Names the old exact-name regex missed.
type names struct {
	ErrBody    string // want fields "names.ErrBody"
	RawBody    []byte // want fields "names.RawBody"
	UserPrompt string // want fields "names.UserPrompt"
	Delta      string // want fields "names.Delta"
	Choices    string // want fields "names.Choices"
	window     string // want fields "names.window"
	buf        []byte // want fields "names.buf"
	// Metadata about content is not content.
	ContentType string
	BodyLen     int
	MessageID   string
	BodySHA     string
	// Content types are not plain.
	Body domain.Content
	Text domain.Text
}

// rawJSON is an alias declared in the repository; bodyBytes a defined type.
type rawJSON = []byte

type bodyBytes []byte

// Types the old type list missed.
type kinds struct {
	Prompt    *string             // want fields "kinds.Prompt"
	Body      *json.RawMessage    // want fields "kinds.Body"
	Payload   map[string]any      // want fields "kinds.Payload"
	Chunks    [][]byte            // want fields "kinds.Chunks"
	content   strings.Builder     // want fields "kinds.content"
	frame     bytes.Buffer        // want fields "kinds.frame"
	Input     rawJSON             // want fields "kinds.Input"
	Document  bodyBytes           // want fields "kinds.Document"
	Messages  []map[string]string // want fields "kinds.Messages"
	Arguments interface{}         // want fields "kinds.Arguments"
}

// Embedded fields and nested anonymous struct types.
type nested struct {
	json.RawMessage // want fields "nested.RawMessage"
	strings.Builder // want fields "nested.Builder"
	Choices         []struct {
		Delta struct {
			Content string // want fields "nested.Choices[].Delta.Content"
		}
	}
}

// A Format of another signature exempts nothing.
type wrongSig struct {
	Prompt string // want fields "wrongSig.Prompt"
}

func (wrongSig) Format() string { return "" }

// Nor does a Format on a pointer receiver: a value prints its fields.
type ptrFormat struct {
	Prompt string // want fields "ptrFormat.Prompt"
}

func (*ptrFormat) Format(f fmt.State, _ rune) {}

// A Format on a value receiver redacts the value and the pointer.
type carrier struct {
	Prompt string
	Model  string
}

func (carrier) Format(f fmt.State, _ rune) { domain.FormatRedacted(f, "carrier") }

// fmt calls no method through an unexported field: a carrier there prints
// raw, by value or by pointer (%s of the holder prints what the pointer
// points to). Content and Text do not (a function holds their bytes), nor
// a pointer two pointers away.
type holders struct {
	req   carrier                        // want fields "holders.req"
	msgs  []domain.ChatCompletionMessage // want fields "holders.msgs"
	ptr   *carrier                       // want fields "holders.ptr"
	body  domain.Content
	msg   domain.Text
	pp    **carrier
	Req   carrier
	Resps []domain.ChatResponse
}

// Struct types declared in a function, named or not.
func locals() int {
	type decoded struct {
		Text string // want fields "locals.decoded.Text"
	}
	var anon struct {
		Query string // want fields "locals.struct@"
	}
	return len(decoded{}.Text) + len(anon.Query)
}

// tokenEvent holds prompt token IDs in plain integer slices: the prompt in
// another encoding. A count is fine.
type tokenEvent struct {
	TokenIDs     []int   // want fields "tokenEvent.TokenIDs"
	tokens       []int32 // want fields "tokenEvent.tokens"
	Batches      [][]int
	PromptTokens int
}

// redactedTokens prints nothing of itself, so its token IDs are fine.
type redactedTokens struct {
	TokenIDs []int
}

func (redactedTokens) Format(f fmt.State, _ rune) {}
