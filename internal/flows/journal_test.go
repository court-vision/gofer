package flows

import (
	"bytes"
	"flag"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/printer"
	"go/token"
	"go/types"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

var writeJournal = flag.Bool("write-journal", false, "write testdata/journal.txt as the code has it now")

const journalFile = "testdata/journal.txt"

// What the code of a handler journals, in the order it is written: Restate may replay a call that
// began on the build before this one, and it fails for good (RT0016) when the steps are others.
// The end-to-end test can't see that, since it runs one build.
//
// So the steps are kept in testdata/journal.txt, with the function that serves each handler, and a
// change to them is a change to that file, which nobody makes without knowing it. What it doesn't see: a condition that changed or a return
// before a step (it reads the steps, not when each is taken), and the fields of a message that is
// sent (the type registry says what may change in those).
func TestAHandlersStepsAreChangedKnowingly(t *testing.T) {
	now := journal(t)
	if *writeJournal {
		if err := os.WriteFile(journalFile, []byte(now), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	was, err := os.ReadFile(journalFile)
	if err != nil {
		t.Fatal(err)
	}
	if first, second, differ := firstDifference(string(was), now); differ {
		t.Fatalf(`the steps that a handler journals have changed:

  %s has %q
  the code has %q

A call that is in flight while this deploys would replay on the new steps and fail for good. Keep the
old handler as it is and serve the change under a new name (README, "Deploys"). When only steps that
no handler had before were added, or nothing can be in flight, write the file again and say why in the
pull request:

  go test ./internal/flows -run TestAHandlersSteps -write-journal`, journalFile, first, second)
	}
}

// journal lists, for each function that is given a handler's context, its journaled steps and the
// functions it hands the context to, nested as the code nests them, then which function serves each
// handler, and then the value of every constant that they name.
func journal(t *testing.T) string {
	t.Helper()
	files, syntax, info := typed(t)
	var listed []string
	constants := map[string]string{}
	served := []string{"(the function that serves each handler)"}
	for _, file := range syntax {
		for _, decl := range file.Decls {
			f, ok := decl.(*ast.FuncDecl)
			if !ok || f.Body == nil {
				continue
			}
			w := walker{files: files, info: info, constants: constants}
			served = append(served, w.served(f.Body)...)
			if !takesContext(info.Defs[f.Name].Type()) {
				continue
			}
			name := nameOf(info.Defs[f.Name].(*types.Func))
			w.walk(f.Body, 1)
			if len(w.lines) > 0 {
				listed = append(listed, name+"\n"+strings.Join(w.lines, "\n")+"\n")
			}
		}
	}
	slices.Sort(listed)
	slices.Sort(served[1:])
	named := []string{"(the constants named above)"}
	for _, name := range slices.Sorted(maps.Keys(constants)) {
		named = append(named, fmt.Sprintf("  %s = %s", name, constants[name]))
	}
	return strings.Join(append(listed, strings.Join(served, "\n")+"\n", strings.Join(named, "\n")+"\n"), "\n")
}

// typed is this package's code with the type of everything in it. The packages it imports are read
// as the compiler left them in the build cache.
func typed(t *testing.T) (*token.FileSet, []*ast.File, *types.Info) {
	t.Helper()
	out, err := exec.Command("go", "list", "-export", "-deps", "-f", "{{.ImportPath}}={{.Export}}", ".").Output()
	if err != nil {
		t.Fatalf("list the packages this one imports: %v", err)
	}
	compiled := map[string]string{}
	for line := range strings.Lines(string(out)) {
		path, file, _ := strings.Cut(strings.TrimSpace(line), "=")
		compiled[path] = file
	}
	files := token.NewFileSet()
	names, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var syntax []*ast.File
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(files, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		syntax = append(syntax, file)
	}
	info := &types.Info{Types: map[ast.Expr]types.TypeAndValue{}, Defs: map[*ast.Ident]types.Object{}, Uses: map[*ast.Ident]types.Object{}}
	check := types.Config{Importer: importer.ForCompiler(files, "gc", func(path string) (io.ReadCloser, error) { return os.Open(compiled[path]) })}
	if _, err := check.Check("flows", files, syntax, info); err != nil {
		t.Fatal(err)
	}
	return files, syntax, info
}

const sdk = "github.com/restatedev/sdk-go"

// fromSDK is the name of a type that Restate's SDK declares, or "" for any other.
func fromSDK(typ types.Type) string {
	if pointer, ok := typ.(*types.Pointer); ok {
		typ = pointer.Elem()
	}
	var name *types.TypeName
	switch at := typ.(type) {
	case *types.Named:
		name = at.Obj()
	case *types.Alias:
		name = at.Obj()
	default:
		return ""
	}
	if name.Pkg() == nil || !strings.HasPrefix(name.Pkg().Path(), sdk) {
		return ""
	}
	return name.Name()
}

// isContext says whether a type is the context of a handler. A RunContext is no such context: it is
// what the inside of a step gets, and nothing there is journaled.
func isContext(typ types.Type) bool {
	name := fromSDK(typ)
	return strings.HasSuffix(name, "Context") && name != "RunContext"
}

// journals says whether a type is what a call of Restate's gives back to go on with: a client, an
// invocation or a future, whose methods are steps too.
func journals(typ types.Type) bool {
	if typ == nil || isContext(typ) || !types.IsInterface(typ) {
		return false
	}
	name := fromSDK(typ)
	return name != "" && name != "TerminalError" && name != "Map" // an error, and a request's headers
}

// takesContext says whether a function is given the context of a handler, whatever it is called by.
func takesContext(typ types.Type) bool {
	if typ == nil {
		return false
	}
	signature, ok := typ.Underlying().(*types.Signature)
	if !ok {
		return false
	}
	for i := range signature.Params().Len() {
		if isContext(signature.Params().At(i).Type()) {
			return true
		}
	}
	return false
}

// nameOf is a function's name, after that of the type it is a method of.
func nameOf(f *types.Func) string {
	of := f.Signature().Recv()
	if of == nil {
		return f.Name()
	}
	typ := of.Type()
	if pointer, ok := typ.(*types.Pointer); ok {
		typ = pointer.Elem()
	}
	return typ.(*types.Named).Obj().Name() + "." + f.Name()
}

// served is the handlers that a function defines, each with its object and the function that runs it:
// Restate finds the code of a call by those two names, so it may not become another function's.
func (w *walker) served(body ast.Node) []string {
	var lines []string
	ast.Inspect(body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) < 2 || w.named(call) != "Handler" {
			return true
		}
		made, ok := call.Args[1].(*ast.CallExpr)
		if !ok || !strings.HasPrefix(w.named(made), "New") || fromSDK(w.info.TypeOf(made)) == "" {
			return true
		}
		object := receiver(call) // x.Handler(...).Handler(...): the first in the chain is the object
		for {
			inner, ok := object.(*ast.CallExpr)
			if !ok || w.named(inner) != "Handler" {
				break
			}
			object = receiver(inner)
		}
		by := w.source(object)
		if define, ok := object.(*ast.CallExpr); ok && len(define.Args) > 0 {
			by = w.source(define.Args[0])
			w.values(define.Args[0])
		}
		w.values(call.Args[0])
		function := w.source(made.Args[0])
		if f := w.declared(made.Args[0]); f != nil {
			function = nameOf(f)
		}
		lines = append(lines, fmt.Sprintf("  %s, %s: %s", by, w.source(call.Args[0]), function))
		return true
	})
	return lines
}

// named is f of x.f(...), or "" for a call that isn't one of a method or another package's.
func (w *walker) named(call *ast.CallExpr) string {
	if fun, ok := unindexed(call.Fun).(*ast.SelectorExpr); ok {
		return fun.Sel.Name
	}
	return ""
}

type walker struct {
	files     *token.FileSet
	info      *types.Info
	constants map[string]string
	lines     []string
}

func (w *walker) add(depth int, line string) {
	w.lines = append(w.lines, strings.Repeat("  ", depth)+line)
}

// nested walks a part of the code that may not run, or may run again, under a line of its own. One
// without a step in it is left out.
func (w *walker) nested(depth int, title string, nodes ...ast.Node) {
	before := len(w.lines)
	w.add(depth, title)
	for _, node := range nodes {
		w.walk(node, depth+1)
	}
	if len(w.lines) == before+1 {
		w.lines = w.lines[:before]
	}
}

func (w *walker) walk(root ast.Node, depth int) {
	ast.Inspect(root, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.IfStmt:
			if n.Init != nil {
				w.walk(n.Init, depth)
			}
			w.walk(n.Cond, depth)
			w.nested(depth, "if", n.Body)
			if n.Else != nil {
				w.nested(depth, "else", n.Else)
			}
			return false
		case *ast.ForStmt, *ast.RangeStmt:
			if node == root {
				return true
			}
			w.nested(depth, "for", node)
			return false
		case *ast.CaseClause:
			parts := make([]ast.Node, len(n.Body))
			for i, stmt := range n.Body {
				parts[i] = stmt
			}
			w.nested(depth, "case", parts...)
			return false
		case *ast.CallExpr:
			w.call(n, depth)
			return false
		case *ast.Ident:
			if f := w.declared(n); f != nil && f.Name() != "Key" && takesContext(f.Type()) {
				w.add(depth, nameOf(f)+", for a call below")
			}
		}
		return true
	})
}

// call adds what a call journals, after what runs before it.
func (w *walker) call(call *ast.CallExpr, depth int) {
	step, of := w.step(call), receiver(call)
	client, chained := of.(*ast.CallExpr)
	switch {
	case step == "":
		w.walk(call.Fun, depth)
	case chained && journals(w.info.TypeOf(of)): // restate.ObjectSend(...).Send(...) is one step
		for _, arg := range client.Args {
			w.walk(arg, depth)
		}
	case of != nil:
		w.walk(of, depth)
	}
	for _, arg := range call.Args {
		if !insideAStep(w.info.TypeOf(arg), arg) {
			w.walk(arg, depth)
		}
	}
	if step != "" {
		w.add(depth, step)
	}
}

// receiver is x of x.f(...).
func receiver(call *ast.CallExpr) ast.Expr {
	if fun, ok := unindexed(call.Fun).(*ast.SelectorExpr); ok {
		return fun.X
	}
	return nil
}

func isFunction(e ast.Expr) bool { _, ok := e.(*ast.FuncLit); return ok }

// insideAStep says whether a function written in place is one that Restate runs as a step: it takes a
// RunContext. What it does isn't journaled, only what it answers. Any other may take steps itself.
func insideAStep(typ types.Type, e ast.Expr) bool {
	if !isFunction(e) {
		return false
	}
	params := typ.Underlying().(*types.Signature).Params()
	for i := range params.Len() {
		if fromSDK(params.At(i).Type()) == "RunContext" {
			return true
		}
	}
	return false
}

// step is what a call adds to the journal, written as in the code but for the functions it is given,
// or "" when it adds nothing. It is one that takes the handler's context, or a method of what such a
// call of Restate's gave back: ObjectSend(...) makes only the client, and its Send is the step.
func (w *walker) step(call *ast.CallExpr) string {
	if w.info.Types[call.Fun].IsType() {
		return ""
	}
	if takesContext(w.info.TypeOf(call.Fun)) {
		name := w.source(unindexed(call.Fun))
		if name == "restate.Key" { // read from the request, not journaled
			return ""
		}
		if f := w.declared(unindexed(call.Fun)); f != nil && f.Pkg().Name() == "flows" {
			name = nameOf(f)
		}
		return name + w.said(call)
	}
	of := receiver(call)
	if of == nil || !journals(w.info.TypeOf(of)) {
		return ""
	}
	name := w.source(of)
	if chained, ok := of.(*ast.CallExpr); ok {
		name = w.step(chained)
	}
	if name == "" {
		return ""
	}
	return name + "." + unindexed(call.Fun).(*ast.SelectorExpr).Sel.Name + w.said(call)
}

// declared is the function that a name stands for, or nil when it is a variable or anything else.
func (w *walker) declared(e ast.Expr) *types.Func {
	switch at := e.(type) {
	case *ast.Ident:
		f, _ := w.info.Uses[at].(*types.Func)
		return f
	case *ast.SelectorExpr:
		return w.declared(at.Sel)
	}
	return nil
}

// said is the arguments of a step, less the context.
func (w *walker) said(call *ast.CallExpr) string {
	said := []string{}
	for _, arg := range call.Args {
		text := w.source(arg)
		if isContext(w.info.TypeOf(arg)) || isFunction(arg) ||
			(strings.HasPrefix(text, "restate.With") && !strings.HasPrefix(text, "restate.WithName")) {
			continue // how often a step is tried isn't journaled, its name is
		}
		said = append(said, text)
		w.values(arg)
	}
	return "(" + strings.Join(said, ", ") + ")"
}

// values keeps the value of every constant that a part of the code names.
func (w *walker) values(in ast.Expr) {
	ast.Inspect(in, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.SelectorExpr:
			w.value(n, n.Sel)
			return false
		case *ast.Ident:
			w.value(n, n)
		}
		return true
	})
}

// value keeps the value of a name that is a constant's.
func (w *walker) value(as ast.Expr, name *ast.Ident) {
	if constant, ok := w.info.Uses[name].(*types.Const); ok && constant.Pkg() != nil {
		w.constants[w.source(as)] = constant.Val().ExactString()
	}
}

// unindexed is f of f[T].
func unindexed(e ast.Expr) ast.Expr {
	switch at := e.(type) {
	case *ast.IndexExpr:
		return at.X
	case *ast.IndexListExpr:
		return at.X
	}
	return e
}

func (w *walker) source(e ast.Expr) string {
	var out bytes.Buffer
	_ = printer.Fprint(&out, w.files, e)
	return strings.Join(strings.Fields(out.String()), " ")
}

func firstDifference(a, b string) (string, string, bool) {
	if a == b {
		return "", "", false
	}
	x, y := strings.Split(a, "\n"), strings.Split(b, "\n")
	for i := range max(len(x), len(y)) {
		was, now := "(the end)", "(the end)"
		if i < len(x) {
			was = x[i]
		}
		if i < len(y) {
			now = y[i]
		}
		if was != now {
			return was, now, true
		}
	}
	return "", "", false
}
