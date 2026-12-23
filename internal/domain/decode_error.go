// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
)

// DescribeDecodeError is why a request body did not decode, for a
// router-sourced message (which logs and spans show) and the client: the
// field and the JSON types for a type mismatch, the byte offset for a
// syntax error. encoding/json's own messages quote the client's input (the
// number that had the wrong type, the character that broke the syntax), so
// they are never passed on. Other errors (the router's own, such as a
// message content that is neither a string nor parts) are kept as they are:
// they quote nothing.
func DescribeDecodeError(err error) string {
	var te *json.UnmarshalTypeError
	var se *json.SyntaxError
	switch {
	case errors.As(err, &te):
		got, _, _ := strings.Cut(te.Value, " ") // "number 3.14159": the kind only
		msg := fmt.Sprintf("expected %s, got %s", jsonKind(te.Type), article(got))
		if safeFieldPath(te.Field) {
			return fmt.Sprintf("field %s: %s", te.Field, msg)
		}
		return msg
	case errors.As(err, &se):
		return fmt.Sprintf("malformed JSON at byte %d", se.Offset)
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "malformed JSON: the body ends early"
	case errors.Is(err, io.EOF):
		return "empty body"
	}
	return err.Error()
}

// safeFieldPath reports whether a decode error's field path can be shown:
// the router's own field names are short, lower-case identifiers joined by
// dots. A path through a map carries the client's key, of any text and
// length, so anything else is left out.
func safeFieldPath(p string) bool {
	if p == "" || len(p) > 64 {
		return false
	}
	for i := 0; i < len(p); i++ {
		switch c := p[i]; {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '_', c == '.':
		default:
			return false
		}
	}
	return true
}

// jsonKind names the JSON value a Go type decodes from.
func jsonKind(t reflect.Type) string {
	if t == nil {
		return "another value"
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return "an integer"
	case reflect.Float32, reflect.Float64:
		return "a number"
	case reflect.String:
		return "a string"
	case reflect.Bool:
		return "a boolean"
	case reflect.Slice, reflect.Array:
		return "an array"
	case reflect.Map, reflect.Struct:
		return "an object"
	}
	return "another value"
}

// article is a JSON kind as encoding/json names it ("number", "object"...),
// with its article.
func article(kind string) string {
	switch kind {
	case "object", "array":
		return "an " + kind
	case "bool":
		return "a boolean"
	case "":
		return "another value"
	}
	return "a " + kind
}
