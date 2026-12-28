package flows

import (
	"bytes"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"os"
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
// So the steps are kept in testdata/journal.txt, and a change to them is a change to that file,
// which nobody makes without knowing it. What it doesn't see is a condition that changed, or a
// return before a step: it reads the steps, not when each is taken.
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

// journal lists, for each function that is given Restate's context, its journaled steps and the
// functions it hands the context to, nested as the code nests them.
func journal(t *testing.T) string {
	t.Helper()
	files := token.NewFileSet()
	packages, err := parser.ParseDir(files, ".", func(f fs.FileInfo) bool { return !strings.HasSuffix(f.Name(), "_test.go") }, 0)
	if err != nil {
		t.Fatal(err)
	}
	var functions []*ast.FuncDecl
	takes := map[string]bool{} // the names of those that are given the context
	for _, file := range packages["flows"].Files {
		for _, decl := range file.Decls {
			if f, ok := decl.(*ast.FuncDecl); ok && f.Body != nil && contextOf(f) != "" {
				functions = append(functions, f)
				takes[f.Name.Name] = true
			}
		}
	}
	var listed []string
	for _, f := range functions {
		w := walker{files: files, ctx: contextOf(f), takes: takes}
		w.walk(f.Body, 1)
		if len(w.lines) > 0 {
			listed = append(listed, nameOf(f)+"\n"+strings.Join(w.lines, "\n")+"\n")
		}
	}
	slices.Sort(listed)
	return strings.Join(listed, "\n")
}

// contextOf is the name f gives the context of a handler, or "" when it isn't given one. A
// RunContext is no such context: it is what the inside of a step gets, and nothing there is journaled.
func contextOf(f *ast.FuncDecl) string {
	for _, param := range f.Type.Params.List {
		typ, ok := param.Type.(*ast.SelectorExpr)
		if !ok || len(param.Names) == 0 || typ.Sel.Name == "RunContext" || !strings.HasSuffix(typ.Sel.Name, "Context") {
			continue
		}
		if from, ok := typ.X.(*ast.Ident); ok && from.Name == "restate" {
			return param.Names[0].Name
		}
	}
	return ""
}

func nameOf(f *ast.FuncDecl) string {
	if f.Recv == nil {
		return f.Name.Name
	}
	typ := f.Recv.List[0].Type
	if star, ok := typ.(*ast.StarExpr); ok {
		typ = star.X
	}
	return fmt.Sprintf("%s.%s", typ.(*ast.Ident).Name, f.Name.Name)
}

type walker struct {
	files *token.FileSet
	ctx   string
	takes map[string]bool
	lines []string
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
			step, inside := w.step(n)
			for _, arg := range append([]ast.Expr{n.Fun}, n.Args...) { // what runs before the call itself
				if inside && isFunction(arg) {
					continue
				}
				w.walk(arg, depth)
			}
			if step != "" {
				w.add(depth, step)
			}
			return false
		}
		return true
	})
}

func isFunction(e ast.Expr) bool { _, ok := e.(*ast.FuncLit); return ok }

// step is what a call adds to the journal, written as in the code but for the functions it is given,
// or "" when it adds nothing. inside says that those functions run in the step, not in the handler.
func (w *walker) step(call *ast.CallExpr) (step string, inside bool) {
	if len(call.Args) == 0 {
		return "", false
	}
	first, ok := call.Args[0].(*ast.Ident)
	if !ok || first.Name != w.ctx {
		return "", false
	}
	name, ours := "", false
	switch fun := unindexed(call.Fun).(type) {
	case *ast.Ident:
		name, ours = fun.Name, w.takes[fun.Name]
	case *ast.SelectorExpr:
		name, ours = fun.Sel.Name, w.takes[fun.Sel.Name]
		if from, ok := fun.X.(*ast.Ident); ok && from.Name == "restate" {
			if name == "Key" {
				return "", false // read from the request, not journaled
			}
			name, ours = "restate."+name, true
		}
	}
	if !ours {
		return "", false
	}
	said := []string{}
	for _, arg := range call.Args[1:] {
		if text := w.source(arg); !isFunction(arg) && !(strings.HasPrefix(text, "restate.With") && !strings.HasPrefix(text, "restate.WithName")) {
			said = append(said, text) // how often a step is tried isn't journaled, its name is
		}
	}
	return fmt.Sprintf("%s(%s)", name, strings.Join(said, ", ")), true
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
