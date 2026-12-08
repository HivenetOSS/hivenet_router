// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// contentFieldName matches the names of fields that hold customer content:
// a body, a prompt, messages, a completion, an input, documents, tools, a
// system prompt, an error message a backend may have filled with the input.
var contentFieldName = regexp.MustCompile(`^(?i)(raw|rawbytes|body|prompt|prompts|messages?|content|contents|text|input|inputs|query|documents?|tools|system|completion|refusal|arguments|data|held|frame|payload|url)$`)

// contentFieldTypes are the plain types that would print customer content
// as is. Content and Text (and named types) are not plain.
var contentFieldTypes = map[string]bool{
	"string": true, "[]byte": true, "json.RawMessage": true, "interface{}": true, "any": true,
	"[]string": true, "[]json.RawMessage": true, "[]interface{}": true, "[]any": true,
}

// notContent lists struct fields that match a content name and a plain type
// but hold no customer content: "<package dir>.<Type>.<Field>": reason.
var notContent = map[string]string{
	"redirect.Site.URL":    "a sibling site's base URL, from the operator's sibling map",
	"logging.logLine.data": "a log line already formatted, queued for the log writer: what reaches it is what the guard protects",
}

// TestContentGuard is the G7 guard (content-free logging enforced by type):
// in every package of the router and the agent, a struct field that holds
// customer content (by its name) is a Content or a Text, or its struct prints
// nothing of its fields (it has a Format method, as the domain carriers do).
// A new plain-string or plain-bytes content field fails here until it is
// typed, or listed in notContent with the reason it holds no content.
func TestContentGuard(t *testing.T) {
	type field struct{ pkg, typ, name, ftype string }
	var found []field
	formatters := map[string]bool{} // "<pkg>.<Type>" with a Format method
	fset := token.NewFileSet()
	err := filepath.WalkDir("..", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		pkg := filepath.Base(filepath.Dir(path))
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv != nil && d.Name.Name == "Format" && len(d.Recv.List) == 1 {
					formatters[pkg+"."+recvName(d.Recv.List[0].Type)] = true
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok {
						continue
					}
					st, ok := ts.Type.(*ast.StructType)
					if !ok {
						continue
					}
					for _, fl := range st.Fields.List {
						ft := exprString(fl.Type)
						if !contentFieldTypes[ft] {
							continue
						}
						for _, n := range fl.Names {
							if contentFieldName.MatchString(n.Name) {
								found = append(found, field{pkg, ts.Name.Name, n.Name, ft})
							}
						}
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var bad []string
	for _, f := range found {
		key := f.pkg + "." + f.typ + "." + f.name
		if formatters[f.pkg+"."+f.typ] || notContent[key] != "" {
			continue
		}
		bad = append(bad, key+" ("+f.ftype+")")
	}
	sort.Strings(bad)
	for _, b := range bad {
		t.Errorf("%s holds customer content as a plain type: make it a domain.Content or domain.Text, give its struct a redacting Format method, or list it in notContent with the reason it holds no content", b)
	}
	if len(found) == 0 {
		t.Fatal("no content field found; the guard would prove nothing")
	}
}

func recvName(e ast.Expr) string {
	if s, ok := e.(*ast.StarExpr); ok {
		e = s.X
	}
	if id, ok := e.(*ast.Ident); ok {
		return id.Name
	}
	return ""
}

func exprString(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return exprString(x.X) + "." + x.Sel.Name
	case *ast.ArrayType:
		if x.Len == nil {
			return "[]" + exprString(x.Elt)
		}
	case *ast.InterfaceType:
		if x.Methods == nil || len(x.Methods.List) == 0 {
			return "interface{}"
		}
	case *ast.StarExpr:
		return "*" + exprString(x.X)
	}
	return ""
}

// structuredLogCalls are logging calls that encode a value with reflection
// (JSON) rather than fmt: a slice of content carriers would print its
// content, since JSON is the wire format. The router and the agent log
// printf-style only (go-log's Debugf/Infof/...), which every carrier redacts.
var structuredLogCalls = regexp.MustCompile(`^(Debugw|Infow|Warnw|Errorw|Fatalw|Panicw|DPanicw|With)$`)

// TestContentGuard_PrintfLogsOnly: no package of the router or the agent logs
// with structured fields (zap.Any / zap.Reflect / the sugared ...w calls) or
// imports log/slog for logging: those encode values as JSON, which keeps
// customer content. A new use fails here.
func TestContentGuard_PrintfLogsOnly(t *testing.T) {
	fset := token.NewFileSet()
	var bad []string
	err := filepath.WalkDir("..", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, imp := range f.Imports {
			if imp.Path.Value == `"log/slog"` && filepath.Base(path) != "content.go" {
				bad = append(bad, path+": imports log/slog")
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			pkg, _ := sel.X.(*ast.Ident)
			switch {
			case pkg != nil && pkg.Name == "zap" && (sel.Sel.Name == "Any" || sel.Sel.Name == "Reflect"):
				bad = append(bad, fset.Position(call.Pos()).String()+": zap."+sel.Sel.Name)
			case structuredLogCalls.MatchString(sel.Sel.Name) && strings.Contains(strings.ToLower(exprString(sel.X)), "log"):
				bad = append(bad, fset.Position(call.Pos()).String()+": "+exprString(sel.X)+"."+sel.Sel.Name)
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range bad {
		t.Errorf("%s: structured logging encodes values as JSON, which keeps customer content; log printf-style (Debugf, Infof, ...)", b)
	}
}
