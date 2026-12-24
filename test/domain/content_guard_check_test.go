// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package domain_test

// The checkers behind the content guards (content_guard_test.go). They work
// on type-checked packages (go/packages), so an import alias, a type alias, a
// method promoted from an embedded field or a logger under any variable name
// resolves to what it is.

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"sort"
	"strings"
	"sync"
	"unicode"

	"golang.org/x/tools/go/packages"
)

const (
	modulePath    = "hivenet_router"
	domainPkgPath = modulePath + "/internal/domain"
	apiPkgPath    = modulePath + "/internal/api"
	zapPkgPath    = "go.uber.org/zap"
	goLogPkgPath  = "github.com/ipfs/go-log/v2"
)

// contentWords are the words of a name that marks customer content: a body,
// a prompt, messages, a completion, an input, documents, tools, a system
// prompt, an error message a backend may have filled with the input, and the
// buffers a stream passes through. A name matches when one of its words
// (camelCase or snake_case, case-insensitive, plural or not) is here.
var contentWords = map[string]bool{
	"body": true, "prompt": true, "message": true, "msg": true, "content": true,
	"text": true, "input": true, "query": true, "document": true, "doc": true,
	"tool": true, "system": true, "completion": true, "refusal": true,
	"argument": true, "arg": true, "data": true, "held": true, "frame": true,
	"payload": true, "buf": true, "buffer": true, "window": true, "chunk": true,
	"delta": true, "choice": true, "raw": true, "url": true, "uri": true,
	"output": true, "reasoning": true, "image": true, "audio": true,
	"instruction": true, "line": true, "part": true,
}

// metadataWords, as the last word of a name, mark metadata about content
// (its type, size, hash, id...), not the content: ContentType, BodyLen,
// MessageID, PromptTokens.
var metadataWords = map[string]bool{
	"type": true, "len": true, "length": true, "size": true, "hash": true,
	"id": true, "count": true, "key": true, "kind": true, "format": true,
	"encoding": true, "limit": true, "max": true, "min": true, "cap": true,
	"name": true, "digest": true, "sha": true, "version": true, "mode": true, "role": true,
	"token": true, "bytes": true, "index": true, "offset": true, "at": true,
	"seen": true, "sent": true, "known": true, "ok": true, "path": true,
}

// nameWords splits a Go name into lower-case words: "rawBodyJSON" is raw,
// body, json; "max_tokens" is max, tokens. A trailing "s" is dropped from
// words longer than three letters ("messages" is message).
func nameWords(name string) []string {
	var words []string
	var cur []rune
	rs := []rune(name)
	flush := func() {
		if len(cur) > 0 {
			w := strings.ToLower(string(cur))
			if len(w) > 3 && strings.HasSuffix(w, "s") && !strings.HasSuffix(w, "ss") {
				w = strings.TrimSuffix(w, "s")
			}
			words = append(words, w)
			cur = cur[:0]
		}
	}
	for i, r := range rs {
		switch {
		case r == '_' || unicode.IsDigit(r):
			flush()
			continue
		case unicode.IsUpper(r) && len(cur) > 0:
			prevLower := unicode.IsLower(rs[i-1])
			nextLower := i+1 < len(rs) && unicode.IsLower(rs[i+1])
			if prevLower || nextLower {
				flush()
			}
		}
		cur = append(cur, r)
	}
	flush()
	return words
}

// contentName reports whether a name marks customer content: one of its
// words is a content word, and its last word is no metadata word.
func contentName(name string) bool {
	words := nameWords(name)
	if len(words) == 0 || (len(words) > 1 && metadataWords[words[len(words)-1]]) {
		return false
	}
	for _, w := range words {
		if contentWords[w] {
			return true
		}
	}
	return false
}

// tokenIDs reports whether a name and a type mark prompt token IDs: a slice
// or array of integers whose name has the word "token" (tokens, TokenIDs,
// promptTokens). Token IDs are the prompt in another encoding: the model's
// public tokenizer turns them back into text.
func tokenIDs(name string, t types.Type) bool {
	var elem types.Type
	switch u := types.Unalias(t).Underlying().(type) {
	case *types.Slice:
		elem = u.Elem()
	case *types.Array:
		elem = u.Elem()
	case *types.Pointer:
		return tokenIDs(name, u.Elem())
	default:
		return false
	}
	if sl, ok := types.Unalias(elem).Underlying().(*types.Slice); ok { // [][]int: a batch
		elem = sl.Elem()
	}
	b, ok := types.Unalias(elem).Underlying().(*types.Basic)
	if !ok || b.Info()&types.IsInteger == 0 || b.Kind() == types.Byte {
		return false
	}
	for _, w := range nameWords(name) {
		if w == "token" || w == "tok" {
			return true
		}
	}
	return false
}

// hasRedactingFormat reports whether t's value method set has
// Format(fmt.State, rune): fmt then calls it for every verb, for t and *t,
// so a value of t prints nothing of its fields. A Format on a pointer
// receiver does not count (a t value would print its fields), nor a method
// of another signature.
func hasRedactingFormat(t types.Type) bool {
	sel := types.NewMethodSet(t).Lookup(nil, "Format")
	if sel == nil {
		return false
	}
	sig, ok := sel.Type().(*types.Signature)
	if !ok || sig.Params().Len() != 2 || sig.Results().Len() != 0 || sig.Variadic() {
		return false
	}
	return isNamed(sig.Params().At(0).Type(), "fmt", "State") &&
		types.Identical(sig.Params().At(1).Type(), types.Typ[types.Int32])
}

func isNamed(t types.Type, pkg, name string) bool {
	n, ok := types.Unalias(t).(*types.Named)
	return ok && n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == pkg && n.Obj().Name() == name
}

// textBuffers are standard types that hold text as is and print it.
var textBuffers = map[string]bool{
	"strings.Builder": true, "strings.Reader": true, "bytes.Buffer": true,
	"bytes.Reader": true, "bufio.Reader": true, "bufio.Writer": true, "bufio.Scanner": true,
}

// plainType reports whether a value of t can hold customer content and
// print it as is: a string or bytes (json.RawMessage and any other type
// whose underlying type is one), an empty interface, a text buffer, and a
// pointer, slice, array, channel or map (its values) of one. A type with a redacting
// Format (Content, Text, the carrier structs) is not plain; neither is a
// struct (its fields are checked where it is declared). Through pointers
// unless ptr is false: fmt prints a pointer nested in a value as an
// address.
func plainType(t types.Type, ptr bool) bool {
	t = types.Unalias(t)
	if n, ok := t.(*types.Named); ok {
		if hasRedactingFormat(n) {
			return false
		}
		if n.Obj().Pkg() != nil && textBuffers[n.Obj().Pkg().Path()+"."+n.Obj().Name()] {
			return true
		}
		if _, isStruct := n.Underlying().(*types.Struct); isStruct {
			return false
		}
		return plainType(n.Underlying(), ptr)
	}
	switch u := t.(type) {
	case *types.Basic:
		return u.Info()&types.IsString != 0
	case *types.Slice:
		if b, ok := types.Unalias(u.Elem()).Underlying().(*types.Basic); ok && b.Kind() == types.Byte {
			return true
		}
		return plainType(u.Elem(), ptr)
	case *types.Array:
		return plainType(u.Elem(), ptr) || isByte(u.Elem())
	case *types.Pointer:
		return ptr && plainType(u.Elem(), ptr)
	case *types.Map:
		return plainType(u.Elem(), ptr) // keys are names, ids...
	case *types.Chan:
		return ptr && plainType(u.Elem(), ptr)
	case *types.Interface:
		return u.Empty()
	}
	return false
}

func isByte(t types.Type) bool {
	b, ok := types.Unalias(t).Underlying().(*types.Basic)
	return ok && b.Kind() == types.Byte
}

// finding is one guard failure: where, the key notContent-style allowlists
// use, and what is wrong.
type finding struct {
	pos token.Position
	key string
	msg string
}

func (f finding) String() string { return fmt.Sprintf("%s: %s: %s", f.pos, f.key, f.msg) }

// relPath is a package's path relative to the module root ("internal/api",
// "cmd/router"); a fixture package outside the module keeps its full path.
func relPath(p *packages.Package) string {
	if p.Module != nil && strings.HasPrefix(p.PkgPath, p.Module.Path+"/") {
		return strings.TrimPrefix(p.PkgPath, p.Module.Path+"/")
	}
	return p.PkgPath
}

// sourceFiles are a package's files the guards check: no generated code
// (test files are not loaded).
func sourceFiles(p *packages.Package) []*ast.File {
	var out []*ast.File
	for _, f := range p.Syntax {
		if !ast.IsGenerated(f) {
			out = append(out, f)
		}
	}
	return out
}

var (
	moduleOnce sync.Once
	modulePkgs []*packages.Package
	moduleErr  error
)

const loadMode = packages.NeedName | packages.NeedFiles | packages.NeedSyntax |
	packages.NeedTypes | packages.NeedTypesInfo | packages.NeedModule

// loadModule type-checks every non-test package of the module (internal/,
// cmd/, and any other package directory), once per test binary.
func loadModule() ([]*packages.Package, error) {
	moduleOnce.Do(func() { modulePkgs, moduleErr = loadPackages("../..", "./...") })
	return modulePkgs, moduleErr
}

func loadPackages(dir string, patterns ...string) ([]*packages.Package, error) {
	pkgs, err := packages.Load(&packages.Config{Mode: loadMode, Dir: dir}, patterns...)
	if err != nil {
		return nil, err
	}
	var errs []string
	packages.Visit(pkgs, nil, func(p *packages.Package) {
		for _, e := range p.Errors {
			errs = append(errs, e.Error())
		}
	})
	if len(errs) > 0 {
		return nil, fmt.Errorf("load: %s", strings.Join(errs, "; "))
	}
	return pkgs, nil
}

// checkFields is TestContentGuard's checker. In every struct type of the
// packages (declared at package level or in a function, named or anonymous,
// nested in another struct's field types, embedded fields included) a field
// whose name marks content and whose type is plain (plainType) fails, unless
// its struct has a redacting Format (hasRedactingFormat) or the field is in
// allow ("<package path>.<Type>.<Field>", relative to the module root).
//
// A struct without a redacting Format also fails on an unexported field
// that reaches a plain content field of another struct (a carrier's
// included) through at most one pointer: fmt calls no method on a value
// read through an unexported field, so it would print that content raw
// (rawLeak).
func checkFields(pkgs []*packages.Package, allow map[string]string) []finding {
	var out []finding
	for _, p := range pkgs {
		rel := relPath(p)
		for _, f := range sourceFiles(p) {
			out = append(out, checkFileFields(p, rel, f, allow)...)
		}
	}
	return out
}

func checkFileFields(p *packages.Package, rel string, f *ast.File, allow map[string]string) []finding {
	var out []finding
	report := func(pos token.Pos, key, msg string) {
		out = append(out, finding{p.Fset.Position(pos), key, msg})
	}
	var checkStruct func(key string, st *types.Struct, exempt bool)
	// walkAnon checks the anonymous struct types in t (a field's type, or a
	// named type that is not a struct), through pointers, slices, maps...
	var walkAnon func(key string, t types.Type)
	walkAnon = func(key string, t types.Type) {
		switch u := types.Unalias(t).(type) {
		case *types.Struct:
			checkStruct(key, u, hasRedactingFormat(u))
		case *types.Pointer:
			walkAnon(key, u.Elem())
		case *types.Slice:
			walkAnon(key+"[]", u.Elem())
		case *types.Array:
			walkAnon(key+"[]", u.Elem())
		case *types.Map:
			walkAnon(key+"[]", u.Elem())
		case *types.Chan:
			walkAnon(key, u.Elem())
		}
	}
	checkStruct = func(key string, st *types.Struct, exempt bool) {
		for i := 0; i < st.NumFields(); i++ {
			fl := st.Field(i)
			fkey := key + "." + fl.Name()
			walkAnon(fkey, fl.Type())
			if exempt || allow[fkey] != "" {
				continue
			}
			if tokenIDs(fl.Name(), fl.Type()) {
				report(fl.Pos(), fkey, fmt.Sprintf("holds prompt token IDs as a plain %s", types.TypeString(fl.Type(), types.RelativeTo(p.Types))))
				continue
			}
			// An embedded field is named after its type: a plain one is
			// content whatever its name (strings.Builder, json.RawMessage).
			if (contentName(fl.Name()) || fl.Embedded()) && plainType(fl.Type(), true) {
				report(fl.Pos(), fkey, fmt.Sprintf("holds customer content as a plain %s", types.TypeString(fl.Type(), types.RelativeTo(p.Types))))
				continue
			}
			if !fl.Exported() {
				if leak := rawLeak(fl.Type(), 1, allow, map[types.Type]bool{}); leak != "" {
					report(fl.Pos(), fkey, "unexported, so fmt prints its content raw: it reaches "+leak)
				}
			}
		}
	}
	// Named types, at package level or in a function body ("<func>.<Type>").
	covered := map[*ast.StructType]bool{}
	checkTypeSpecs := func(n ast.Node, prefix string) {
		ast.Inspect(n, func(n ast.Node) bool {
			ts, ok := n.(*ast.TypeSpec)
			if !ok {
				return true
			}
			ast.Inspect(ts.Type, func(m ast.Node) bool {
				if s, ok := m.(*ast.StructType); ok {
					covered[s] = true
				}
				return true
			})
			tn, ok := p.TypesInfo.Defs[ts.Name].(*types.TypeName)
			if !ok || tn.IsAlias() {
				return true
			}
			key := prefix + ts.Name.Name
			if st, ok := tn.Type().Underlying().(*types.Struct); ok {
				checkStruct(key, st, hasRedactingFormat(tn.Type()))
			} else {
				walkAnon(key, tn.Type().Underlying())
			}
			return true
		})
	}
	for _, d := range f.Decls {
		if fd, ok := d.(*ast.FuncDecl); ok {
			checkTypeSpecs(fd, rel+"."+fd.Name.Name+".")
		} else {
			checkTypeSpecs(d, rel+".")
		}
	}
	// Anonymous struct types outside any type declaration: a local variable,
	// a composite literal, a parameter. Nested ones are reached through
	// their outer struct.
	var stack []ast.Node
	var fn string
	ast.Inspect(f, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		stack = append(stack, n)
		if d, ok := n.(*ast.FuncDecl); ok {
			fn = d.Name.Name
		}
		s, ok := n.(*ast.StructType)
		if !ok || covered[s] {
			return true
		}
		for _, a := range stack[:len(stack)-1] {
			if _, nested := a.(*ast.StructType); nested {
				return true
			}
		}
		if st, ok := p.TypesInfo.TypeOf(s).(*types.Struct); ok {
			line := p.Fset.Position(s.Pos()).Line
			checkStruct(fmt.Sprintf("%s.%s.struct@%d", rel, fn, line), st, hasRedactingFormat(st))
		}
		return true
	})
	return out
}

// rawLeak describes the first plain content field fmt would reach in a
// value of t without calling a method (as under an unexported field), or
// "": not fields in allow, nor types from outside the module, and through
// at most derefs pointers. fmt prints a
// pointer there as an address, except under a verb that does not fit it
// (%s, %q...), when it prints what the pointer points to, once, with %v
// (and further pointers as addresses).
func rawLeak(t types.Type, derefs int, allow map[string]string, seen map[types.Type]bool) string {
	t = types.Unalias(t)
	if p, ok := t.(*types.Pointer); ok {
		if derefs == 0 {
			return ""
		}
		return rawLeak(p.Elem(), derefs-1, allow, seen)
	}
	if n, ok := t.(*types.Named); ok && (n.Obj().Pkg() == nil || !strings.HasPrefix(n.Obj().Pkg().Path(), modulePath+"/")) {
		return "" // a type from outside the module: its names say nothing of customer content
	}
	if seen[t] {
		return ""
	}
	seen[t] = true
	defer delete(seen, t)
	switch u := t.Underlying().(type) {
	case *types.Struct:
		name := "struct"
		if n, ok := t.(*types.Named); ok {
			name = n.Obj().Name()
			if n.Obj().Pkg() != nil {
				name = n.Obj().Pkg().Name() + "." + name
			}
		}
		for i := 0; i < u.NumFields(); i++ {
			fl := u.Field(i)
			key := ""
			if n, ok := t.(*types.Named); ok && n.Obj().Pkg() != nil {
				key = strings.TrimPrefix(n.Obj().Pkg().Path(), modulePath+"/") + "." + n.Obj().Name() + "." + fl.Name()
			}
			if allow[key] != "" {
				continue
			}
			if contentName(fl.Name()) && plainType(fl.Type(), false) {
				return name + "." + fl.Name()
			}
			if leak := rawLeak(fl.Type(), derefs, allow, seen); leak != "" {
				return name + "." + fl.Name() + " > " + leak
			}
		}
	case *types.Slice:
		return rawLeak(u.Elem(), derefs, allow, seen)
	case *types.Array:
		return rawLeak(u.Elem(), derefs, allow, seen)
	case *types.Map:
		if l := rawLeak(u.Key(), derefs, allow, seen); l != "" {
			return l
		}
		return rawLeak(u.Elem(), derefs, allow, seen)
	}
	return ""
}

// funcOf is the function or method a call calls, if it is a declared one.
func funcOf(info *types.Info, call *ast.CallExpr) *types.Func {
	var id *ast.Ident
	switch fun := ast.Unparen(call.Fun).(type) {
	case *ast.Ident:
		id = fun
	case *ast.SelectorExpr:
		id = fun.Sel
	case *ast.IndexExpr: // a generic function instantiated explicitly
		if s, ok := fun.X.(*ast.SelectorExpr); ok {
			id = s.Sel
		} else if i, ok := fun.X.(*ast.Ident); ok {
			id = i
		}
	}
	if id == nil {
		return nil
	}
	fn, _ := info.Uses[id].(*types.Func)
	return fn
}

// recvPkg is the package path of a method's receiver type ("" for a
// function), and the receiver type's name.
func recvPkg(fn *types.Func) (string, string) {
	sig, ok := fn.Type().(*types.Signature)
	if !ok || sig.Recv() == nil {
		return "", ""
	}
	t := sig.Recv().Type()
	if p, ok := t.(*types.Pointer); ok {
		t = p.Elem()
	}
	switch n := types.Unalias(t).(type) {
	case *types.Named:
		if n.Obj().Pkg() != nil {
			return n.Obj().Pkg().Path(), n.Obj().Name()
		}
	}
	return "", ""
}

func fnPkg(fn *types.Func) string {
	if fn.Pkg() == nil {
		return ""
	}
	return fn.Pkg().Path()
}

// structuredFuncs are the zap field constructors that encode a value with
// reflection or its own marshaller (JSON), which keeps customer content.
var structuredFuncs = map[string]bool{
	"Any": true, "Reflect": true, "Object": true, "Inline": true, "Array": true,
	"Objects": true, "ObjectValues": true, "Dict": true, "DictObject": true,
}

// structuredMethods are the SugaredLogger methods that take loosely typed
// key-value pairs and encode the values with reflection (zap.Any).
var structuredMethods = map[string]bool{
	"Debugw": true, "Infow": true, "Warnw": true, "Errorw": true, "DPanicw": true,
	"Panicw": true, "Fatalw": true, "Logw": true, "With": true, "WithLazy": true,
}

// checkStructuredLogs is TestContentGuard_PrintfLogsOnly's checker: no
// import of log/slog (but domain's content.go, for LogValue), no zap field
// that encodes a value with reflection (structuredFuncs, under any import
// name), no SugaredLogger key-value call (structuredMethods, on any
// variable, go-log's logger included: its methods are the SugaredLogger's).
func checkStructuredLogs(pkgs []*packages.Package) []finding {
	var out []finding
	for _, p := range pkgs {
		for _, f := range sourceFiles(p) {
			fname := p.Fset.Position(f.Pos()).Filename
			for _, imp := range f.Imports {
				ownLogValue := p.PkgPath == domainPkgPath && strings.HasSuffix(fname, "/content.go")
				if imp.Path.Value == `"log/slog"` && !ownLogValue {
					out = append(out, finding{p.Fset.Position(imp.Pos()), "log/slog", "imports log/slog"})
				}
			}
			ast.Inspect(f, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.SelectorExpr:
					fn, ok := p.TypesInfo.Uses[x.Sel].(*types.Func)
					if !ok {
						return true
					}
					rp, rn := recvPkg(fn)
					switch {
					case rp == "" && fnPkg(fn) == zapPkgPath && structuredFuncs[fn.Name()]:
						out = append(out, finding{p.Fset.Position(x.Pos()), "zap." + fn.Name(), "a zap field encoded with reflection"})
					case rp == zapPkgPath && rn == "SugaredLogger" && structuredMethods[fn.Name()]:
						out = append(out, finding{p.Fset.Position(x.Pos()), "SugaredLogger." + fn.Name(), "a key-value log call (values encoded with reflection)"})
					}
				}
				return true
			})
		}
	}
	return out
}

// logSink reports whether a call writes its arguments to a log, an error
// string or a span, and names it: a logger method (zap, go-log, the
// standard log), a zap field constructor, fmt.Errorf, errors.New,
// fmt.Print*, the standard log functions, a span method, an OpenTelemetry
// attribute constructor, panic.
func logSink(info *types.Info, call *ast.CallExpr) (string, bool) {
	if id, ok := ast.Unparen(call.Fun).(*ast.Ident); ok {
		if b, ok := info.Uses[id].(*types.Builtin); ok && b.Name() == "panic" {
			return "panic", true
		}
	}
	fn := funcOf(info, call)
	if fn == nil {
		return "", false
	}
	rp, rn := recvPkg(fn)
	switch {
	case rp == zapPkgPath, rp == goLogPkgPath, rp == "log":
		return rn + "." + fn.Name(), true
	case rp == "" && routerErrorFuncs[fnPkg(fn)+"."+fn.Name()] && hasSourceRouter(info, call):
		// A router-sourced error message is shown in logs and span status
		// (a backend-sourced one is the engine's own text and is not).
		return fn.Name() + " (a router-sourced error message)", true
	case rp == "" && fnPkg(fn) == "fmt" && strings.HasPrefix(fn.Name(), "Fprint") && len(call.Args) > 0 && isStdStream(info, call.Args[0]):
		return "fmt." + fn.Name() + " to a standard stream", true
	case rp == "go.opentelemetry.io/otel/trace" && rn == "Span":
		switch fn.Name() {
		case "SetStatus", "RecordError", "AddEvent", "SetAttributes", "SetName":
			return "span." + fn.Name(), true
		}
	case rp != "":
		return "", false
	}
	switch pkg := fnPkg(fn); {
	case pkg == zapPkgPath, pkg == "log", pkg == "go.opentelemetry.io/otel/attribute":
		return fn.Pkg().Name() + "." + fn.Name(), true
	case pkg == "fmt" && (fn.Name() == "Errorf" || fn.Name() == "Print" || fn.Name() == "Printf" || fn.Name() == "Println"):
		return "fmt." + fn.Name(), true
	case pkg == "errors" && fn.Name() == "New":
		return "errors.New", true
	case pkg == "go.opentelemetry.io/otel/trace" && (fn.Name() == "WithAttributes"):
		return "trace." + fn.Name(), true
	}
	return "", false
}

// routerErrorFuncs build a router-sourced error from a message: it is shown
// in logs and span status, so it is a sink like a log call.
var routerErrorFuncs = map[string]bool{
	domainPkgPath + ".NewRouterError":    true,
	apiPkgPath + ".writeRouterError":     true,
	apiPkgPath + ".abortWithRouterError": true,
}

// hasSourceRouter reports whether a call passes domain.SourceRouter.
func hasSourceRouter(info *types.Info, call *ast.CallExpr) bool {
	for _, a := range call.Args {
		var id *ast.Ident
		switch x := ast.Unparen(a).(type) {
		case *ast.Ident:
			id = x
		case *ast.SelectorExpr:
			id = x.Sel
		}
		if id == nil {
			continue
		}
		if c, ok := info.Uses[id].(*types.Const); ok && c.Name() == "SourceRouter" && c.Pkg() != nil && c.Pkg().Path() == domainPkgPath {
			return true
		}
	}
	return false
}

// routerMessageName reports whether e is a variable named msg or message
// that carries nothing by assignment: the usual name of a message the
// router composed itself, which the name rule alone would report in every
// router-error call.
func routerMessageName(info *types.Info, e ast.Expr, tainted map[types.Object]string) bool {
	id, ok := ast.Unparen(e).(*ast.Ident)
	if !ok || (id.Name != "msg" && id.Name != "message") {
		return false
	}
	obj := info.ObjectOf(id)
	return obj != nil && tainted[obj] == ""
}

// isStdStream reports whether e is os.Stderr or os.Stdout.
func isStdStream(info *types.Info, e ast.Expr) bool {
	sel, ok := ast.Unparen(e).(*ast.SelectorExpr)
	if !ok {
		return false
	}
	v, ok := info.Uses[sel.Sel].(*types.Var)
	return ok && v.Pkg() != nil && v.Pkg().Path() == "os" && (v.Name() == "Stderr" || v.Name() == "Stdout")
}

// isRevealCall reports whether e calls Content.Bytes or Text.Reveal.
func isRevealCall(info *types.Info, e ast.Expr) (string, bool) {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return "", false
	}
	fn := funcOf(info, call)
	if fn == nil {
		return "", false
	}
	rp, rn := recvPkg(fn)
	if rp == domainPkgPath && ((rn == "Content" && fn.Name() == "Bytes") || (rn == "Text" && fn.Name() == "Reveal")) {
		return rn + "." + fn.Name(), true
	}
	return "", false
}

func isJSONMarshal(info *types.Info, call *ast.CallExpr) bool {
	fn := funcOf(info, call)
	return fn != nil && fnPkg(fn) == "encoding/json" && (fn.Name() == "Marshal" || fn.Name() == "MarshalIndent")
}

// checkLogArgs is TestContentGuard_LogArgs's checker. No argument of a log
// sink (logSink) is, or is built from (a conversion, a concatenation, an
// index or slice, a call returning a string or bytes):
//   - a variable or a field whose name marks content (contentName) and
//     whose type is plain (plainType);
//   - a plain field of a carrier (a struct with a redacting Format): the
//     carrier redacts itself, not a field read out of it;
//   - Content.Bytes() or Text.Reveal(): the content itself;
//   - the result of json.Marshal or json.MarshalIndent, called there or
//     assigned to a variable in the same function: JSON keeps content;
//   - a format string with %p, which fmt applies before Format: a carrier
//     printed with it shows its fields.
//
// allowArgs lists "<package path>.<func>: <expr>" with the reason it holds
// no content; allowFields lists fields as checkFields does.
func checkLogArgs(pkgs []*packages.Package, allowArgs, allowFields map[string]string) []finding {
	var out []finding
	for _, p := range pkgs {
		rel := relPath(p)
		info := p.TypesInfo
		for _, f := range sourceFiles(p) {
			for _, decl := range f.Decls {
				// A function, or a package-level declaration (its function
				// literals): "<func>" or "var" in the allowlist key.
				name, body := "var", ast.Node(decl)
				if fd, ok := decl.(*ast.FuncDecl); ok {
					if fd.Body == nil {
						continue
					}
					name, body = fd.Name.Name, fd.Body
					if fd.Recv != nil && len(fd.Recv.List) == 1 {
						name = recvTypeName(fd.Recv.List[0].Type) + "." + name
					}
				}
				tainted := taintedVars(info, body, allowFields)
				ast.Inspect(body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					sink, ok := logSink(info, call)
					if !ok {
						return true
					}
					for _, arg := range call.Args {
						// %p is the one verb fmt applies before any Format
						// method: a carrier struct under it prints its fields.
						if lit, ok := arg.(*ast.BasicLit); ok && lit.Kind == token.STRING && strings.Contains(strings.ReplaceAll(lit.Value, "%%", ""), "%p") {
							out = append(out, finding{p.Fset.Position(arg.Pos()), rel + "." + name + ": %p", sink + " is given %p, which skips every redacting Format"})
							continue
						}
						if strings.HasSuffix(sink, "(a router-sourced error message)") && routerMessageName(info, arg, tainted) {
							continue
						}
						why := taint(info, arg, tainted, allowFields)
						if why == "" {
							continue
						}
						key := rel + "." + name + ": " + exprText(arg)
						if allowArgs[key] != "" {
							continue
						}
						out = append(out, finding{p.Fset.Position(arg.Pos()), key, sink + " is given " + why})
					}
					return true
				})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].pos.String() < out[j].pos.String() })
	return out
}

// taintedVars are the variables of a function body that carry customer
// content by assignment, with the reason: the result of json.Marshal /
// json.MarshalIndent, or any expression that taint reports (a copy of
// content under another name, a helper's result, a Sprintf of it), followed
// until nothing new is found. Only plain variables are followed: one that
// redacts itself stays safe.
func taintedVars(info *types.Info, body ast.Node, allowFields map[string]string) map[types.Object]string {
	vars := map[types.Object]string{}
	for changed := true; changed; {
		changed = false
		ast.Inspect(body, func(n ast.Node) bool {
			var lhs, rhs []ast.Expr
			switch s := n.(type) {
			case *ast.AssignStmt:
				lhs, rhs = s.Lhs, s.Rhs
			case *ast.ValueSpec:
				for _, id := range s.Names {
					lhs = append(lhs, id)
				}
				rhs = s.Values
			default:
				return true
			}
			if len(lhs) == 0 {
				return true
			}
			why := ""
			for _, r := range rhs {
				if call, ok := ast.Unparen(r).(*ast.CallExpr); ok && isJSONMarshal(info, call) {
					why = "a value encoded as JSON (json.Marshal keeps content)"
				} else if w := taint(info, r, vars, allowFields); w != "" && why == "" {
					why = "assigned from customer content (" + w + ")"
				}
			}
			if why == "" {
				return true
			}
			for i, l := range lhs {
				id, ok := l.(*ast.Ident)
				if !ok || id.Name == "_" {
					continue
				}
				obj := info.ObjectOf(id)
				if obj == nil || vars[obj] != "" {
					continue
				}
				// With several results (b, err := f(x)) only the first is the value.
				if len(rhs) == 1 && i > 0 {
					continue
				}
				if !plainType(obj.Type(), true) && !tokenIDs(id.Name, obj.Type()) {
					continue
				}
				vars[obj], changed = why, true
			}
			return true
		})
	}
	return vars
}

// taint says why e carries customer content, or "".
func taint(info *types.Info, e ast.Expr, tainted map[types.Object]string, allowFields map[string]string) string {
	e = ast.Unparen(e)
	switch x := e.(type) {
	case *ast.BinaryExpr:
		if w := taint(info, x.X, tainted, allowFields); w != "" {
			return w
		}
		return taint(info, x.Y, tainted, allowFields)
	case *ast.UnaryExpr:
		return taint(info, x.X, tainted, allowFields)
	case *ast.StarExpr:
		return taint(info, x.X, tainted, allowFields)
	case *ast.IndexExpr:
		return taint(info, x.X, tainted, allowFields)
	case *ast.SliceExpr:
		return taint(info, x.X, tainted, allowFields)
	case *ast.CallExpr:
		if tv, ok := info.Types[x.Fun]; ok && tv.IsType() && len(x.Args) == 1 {
			return taint(info, x.Args[0], tainted, allowFields) // a conversion
		}
		if m, ok := isRevealCall(info, x); ok {
			return "the content itself (" + m + ")"
		}
		if isJSONMarshal(info, x) {
			return "a value encoded as JSON (json.Marshal keeps content)"
		}
		// A call that returns text built from content (strings.TrimSpace,
		// fmt.Sprintf, a truncation) carries it on.
		if t := info.TypeOf(x); t == nil || !plainType(t, false) {
			return ""
		}
		for _, a := range x.Args {
			if w := taint(info, a, tainted, allowFields); w != "" {
				return w
			}
		}
		if sel, ok := ast.Unparen(x.Fun).(*ast.SelectorExpr); ok {
			if _, isMethod := info.Selections[sel]; isMethod {
				return taint(info, sel.X, tainted, allowFields)
			}
		}
	case *ast.Ident:
		obj := info.ObjectOf(x)
		if obj == nil {
			return ""
		}
		if why := tainted[obj]; why != "" {
			return x.Name + ", " + why
		}
		if _, isVar := obj.(*types.Var); isVar && contentName(x.Name) && plainType(obj.Type(), true) {
			return x.Name + ", customer content as a plain " + obj.Type().String()
		}
		if _, isVar := obj.(*types.Var); isVar && tokenIDs(x.Name, obj.Type()) {
			return x.Name + ", prompt token IDs as a plain " + obj.Type().String()
		}
	case *ast.SelectorExpr:
		sel, ok := info.Selections[x]
		if !ok || sel.Kind() != types.FieldVal {
			return ""
		}
		t := info.TypeOf(x)
		if allowFields[fieldKey(sel)] == "" && tokenIDs(x.Sel.Name, t) {
			return x.Sel.Name + ", prompt token IDs as a plain " + t.String()
		}
		if !plainType(t, true) || allowFields[fieldKey(sel)] != "" {
			return ""
		}
		if recv := sel.Recv(); hasRedactingFormat(derefType(recv)) {
			return x.Sel.Name + ", a plain field of the carrier " + types.TypeString(derefType(recv), nil)
		}
		if contentName(x.Sel.Name) {
			return x.Sel.Name + ", customer content as a plain " + t.String()
		}
	}
	return ""
}

// fieldKey is the allowlist key of a selected field: "<package path>.<Type>.<Field>",
// the type being the struct that declares it (through embedded fields).
func fieldKey(sel *types.Selection) string {
	t := derefType(sel.Recv())
	idx := sel.Index()
	for _, i := range idx[:len(idx)-1] {
		st, ok := t.Underlying().(*types.Struct)
		if !ok {
			return ""
		}
		t = derefType(st.Field(i).Type())
	}
	n, ok := types.Unalias(t).(*types.Named)
	if !ok || n.Obj().Pkg() == nil {
		return ""
	}
	return strings.TrimPrefix(n.Obj().Pkg().Path(), modulePath+"/") + "." + n.Obj().Name() + "." + sel.Obj().Name()
}

func derefType(t types.Type) types.Type {
	if p, ok := types.Unalias(t).(*types.Pointer); ok {
		return p.Elem()
	}
	return t
}

func recvTypeName(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.StarExpr:
		return recvTypeName(x.X)
	case *ast.IndexExpr:
		return recvTypeName(x.X)
	case *ast.IndexListExpr:
		return recvTypeName(x.X)
	case *ast.Ident:
		return x.Name
	}
	return ""
}

// exprText is a short source form of e, for allowlist keys.
func exprText(e ast.Expr) string {
	return types.ExprString(e)
}
