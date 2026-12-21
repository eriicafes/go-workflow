// Package check provides Analyzer, a static analyzer that reports runners
// that cannot replay deterministically and calls that misuse the workflow API.
// The workflowcheck command runs it with go vet, and workflowdev runs it before
// every go-dev start or reload.
package check

import (
	"bytes"
	"go/ast"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/eriicafes/go-workflow/internal/directive"
	"github.com/eriicafes/go-workflow/internal/workflowgen"
	"golang.org/x/tools/go/analysis"
)

const workflowPackage = "github.com/eriicafes/go-workflow"

// Analyzer checks that every function passed to workflow.Register is a named runner
// function or method whose input type is a workflow.
//
// In runners, it reports operations that break replay, such as goroutines,
// select, ranging over maps, time.Now, and I/O or randomness outside steps,
// allowing calls that read from workflow.RandReader. It also reports stream
// access outside steps, steps that are not named functions or that capture
// variables instead of taking them as input, and malformed //workflow:
// directives or functions they cannot register.
var Analyzer = &analysis.Analyzer{Name: "workflowcheck", Doc: "reports invalid or non-deterministic workflows", Run: run}

func run(pass *analysis.Pass) (any, error) {
	declarations := map[*types.Func]*ast.FuncDecl{}
	for _, file := range pass.Files {
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			if object, ok := pass.TypesInfo.Defs[function.Name].(*types.Func); ok {
				declarations[object] = function
			}
		}
	}
	checkDirectives(pass)
	for function, declaration := range declarations {
		if isWorkflowFunction(function) {
			checkBody(pass, declaration.Body)
		}
	}
	for _, file := range pass.Files {
		ast.Inspect(file, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok || !isSDKCall(pass, call, "Register") || len(call.Args) != 2 {
				return true
			}
			argument := call.Args[1]
			function := namedFunction(pass, argument)
			if function == nil {
				pass.Reportf(argument.Pos(), "workflow.Register requires a named workflow function or method")
				return true
			}
			validateWorkflow(pass, argument, function)
			return true
		})
	}
	return nil, nil
}

// checkDirectives reports malformed //workflow: directives, marked functions
// that workflowgen cannot register, and a generated file that does not match
// the package's directives.
func checkDirectives(pass *analysis.Pass) {
	for _, file := range pass.Files {
		directives, errs := directive.File(file)
		for _, err := range errs {
			pass.Reportf(err.Pos, "%s", err.Message)
		}
		for _, marked := range directives {
			function, ok := pass.TypesInfo.Defs[marked.Func.Name].(*types.Func)
			if !ok {
				continue
			}
			if message := directive.Check(marked.Kind, function); message != "" {
				pass.Reportf(marked.Pos, "%s", message)
			}
		}
	}
	entries, _ := workflowgen.Entries(pass.Fset, pass.Files, pass.TypesInfo)
	checkGenerated(pass, entries)
}

// checkGenerated reports each marked function the package's generated file
// does not register, or else a generated file whose content is not what
// workflowgen writes for the package now.
func checkGenerated(pass *analysis.Pass, entries []workflowgen.Entry) {
	var generated *ast.File
	var path string
	for _, file := range pass.Files {
		if name := pass.Fset.File(file.FileStart).Name(); filepath.Base(name) == workflowgen.FileName {
			generated, path = file, name
		}
	}
	if generated == nil && len(entries) == 0 {
		return
	}
	var content []byte
	if generated != nil {
		read := pass.ReadFile
		if read == nil {
			read = os.ReadFile
		}
		var err error
		if content, err = read(path); err != nil || !workflowgen.IsGenerated(content) {
			return
		}
	}
	registered := map[types.Object]bool{}
	if generated != nil {
		ast.Inspect(generated, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if ok && len(call.Args) > 1 && (isSDKCall(pass, call, "Register") || isSDKCall(pass, call, "RegisterStep") || isSDKCall(pass, call, "RegisterRollback")) {
				if name, ok := call.Args[1].(*ast.Ident); ok {
					registered[pass.TypesInfo.Uses[name]] = true
				}
			}
			return true
		})
	}
	missing := false
	for _, entry := range entries {
		if !registered[pass.Pkg.Scope().Lookup(entry.Name)] {
			missing = true
			pass.Reportf(entry.Pos, "%s is not registered in %s, run workflowgen", entry.Name, workflowgen.FileName)
		}
	}
	if !missing && generated != nil && (len(entries) == 0 || !bytes.Equal(content, workflowgen.Source(pass.Pkg.Name(), declaredOutside(pass, generated), entries))) {
		pass.Reportf(generated.Package, "%s is out of date, run workflowgen", workflowgen.FileName)
	}
}

// declaredOutside reports whether pass's package declares a name in a file
// other than generated.
func declaredOutside(pass *analysis.Pass, generated *ast.File) func(string) bool {
	return func(name string) bool {
		object := pass.Pkg.Scope().Lookup(name)
		return object != nil && (object.Pos() < generated.FileStart || object.Pos() > generated.FileEnd)
	}
}

func namedFunction(pass *analysis.Pass, expression ast.Expr) *types.Func {
	switch expression := expression.(type) {
	case *ast.Ident:
		function, _ := pass.TypesInfo.ObjectOf(expression).(*types.Func)
		return function
	case *ast.SelectorExpr:
		function, _ := pass.TypesInfo.ObjectOf(expression.Sel).(*types.Func)
		return function
	default:
		return nil
	}
}

func validateWorkflow(pass *analysis.Pass, position ast.Expr, function *types.Func) {
	signature, ok := function.Type().(*types.Signature)
	if !ok || signature.Params().Len() != 2 || signature.Results().Len() != 2 || !isContextType(signature.Params().At(0).Type()) || !types.Identical(signature.Results().At(1).Type(), types.Universe.Lookup("error").Type()) {
		pass.Reportf(position.Pos(), "workflow function must be func(context.Context, NamedInput) (Output, error)")
		return
	}
	input, output := signature.Params().At(1).Type(), signature.Results().At(0).Type()
	named, ok := input.(*types.Named)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Name() == "" {
		pass.Reportf(position.Pos(), "workflow input must be a named package type")
		return
	}
	methodSet := types.NewMethodSet(input)
	selection := methodSet.Lookup(nil, "Workflow")
	if selection == nil {
		pass.Reportf(position.Pos(), "%s must declare Workflow(%s)", input, output)
		return
	}
	method, ok := selection.Obj().Type().(*types.Signature)
	if !ok || method.Params().Len() != 1 || !types.Identical(method.Params().At(0).Type(), output) || method.Results().Len() != 0 {
		pass.Reportf(position.Pos(), "%s must declare Workflow(%s)", input, output)
	}
}

func isWorkflowFunction(function *types.Func) bool {
	signature, ok := function.Type().(*types.Signature)
	if !ok || signature.Params().Len() != 2 || signature.Results().Len() != 2 {
		return false
	}
	if !isContextType(signature.Params().At(0).Type()) || !types.Identical(signature.Results().At(1).Type(), types.Universe.Lookup("error").Type()) {
		return false
	}
	input, output := signature.Params().At(1).Type(), signature.Results().At(0).Type()
	named, ok := input.(*types.Named)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Name() == "" {
		return false
	}
	selection := types.NewMethodSet(input).Lookup(nil, "Workflow")
	if selection == nil {
		return false
	}
	method, ok := selection.Obj().Type().(*types.Signature)
	return ok && method.Params().Len() == 1 &&
		types.Identical(method.Params().At(0).Type(), output) &&
		method.Results().Len() == 0
}

func isContextType(value types.Type) bool {
	named, ok := value.(*types.Named)
	if !ok || named.Obj().Pkg() == nil {
		return false
	}
	return named.Obj().Pkg().Path() == "context" && named.Obj().Name() == "Context"
}

func checkBody(pass *analysis.Pass, body *ast.BlockStmt) {
	// Durable step closures are validated independently, and their bodies may
	// perform step-only operations. Every other function literal in a runner,
	// such as a Then callback or a local helper, runs in workflow context.
	steps := map[*ast.FuncLit]bool{}
	readers := seedReaders(pass, body)
	ast.Inspect(body, func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.FuncLit:
			return !steps[node]
		case *ast.GoStmt:
			pass.Reportf(node.Pos(), "workflow body must not start a goroutine, use workflow.Background instead")
		case *ast.SelectStmt:
			pass.Reportf(node.Pos(), "workflow body must not select on channels")
		case *ast.RangeStmt:
			if typeOf := pass.TypesInfo.TypeOf(node.X); typeOf != nil {
				if _, mapRange := typeOf.Underlying().(*types.Map); mapRange {
					pass.Reportf(node.Pos(), "workflow body must not range over a map")
				}
			}
		case *ast.CallExpr:
			if isSDKCall(pass, node, "Writer") || isSDKCall(pass, node, "Reader") ||
				isSDKMethod(pass, node, "Writer") || isSDKMethod(pass, node, "Reader") ||
				isSDKMethod(pass, node, "RespondWith") {
				pass.Reportf(node.Pos(), "workflow stream access and webhook responses require a durable step")
			}
			if banned, ok := bannedCall(pass, node); ok && !readsSeed(pass, node, readers) {
				if strings.HasPrefix(banned, "context.With") {
					pass.Reportf(node.Pos(), "workflow body calls %s, use workflow.WithCancel/WithCancelCause and durable timers instead", banned)
				} else if banned == "time.Now" || banned == "time.Since" || banned == "time.Until" {
					pass.Reportf(node.Pos(), "workflow body calls %s, use workflow.Now instead", banned)
				} else if strings.HasPrefix(banned, "time.") {
					pass.Reportf(node.Pos(), "workflow body calls %s, use workflow.Sleep instead", banned)
				} else if strings.HasPrefix(banned, "crypto/rand.") || strings.HasPrefix(banned, "math/rand") {
					pass.Reportf(node.Pos(), "workflow body calls %s, use workflow.RandReader instead", banned)
				} else {
					pass.Reportf(node.Pos(), "workflow body calls %s, use workflow.Step or workflow.Background instead", banned)
				}
			}
			if isDurableOperation(pass, node) {
				if closure := validateStepFunction(pass, node); closure != nil {
					steps[closure] = true
				}
			}
		}
		return true
	})
}

func isSDKMethod(pass *analysis.Pass, call *ast.CallExpr, name string) bool {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != name {
		return false
	}
	function, ok := pass.TypesInfo.ObjectOf(selector.Sel).(*types.Func)
	return ok && function.Pkg() != nil && function.Pkg().Path() == workflowPackage
}

// validateStepFunction checks the step function of a durable operation and
// returns it when it is an inline closure.
func validateStepFunction(pass *analysis.Pass, call *ast.CallExpr) *ast.FuncLit {
	index := 1
	if isSDKCall(pass, call, "Go") {
		index = 2
	}
	if len(call.Args) <= index {
		return nil
	}
	if closure, ok := call.Args[index].(*ast.FuncLit); ok {
		validateClosure(pass, closure)
		return closure
	}
	function := namedFunction(pass, call.Args[index])
	if function == nil {
		pass.Reportf(call.Args[index].Pos(), "durable step must be a named function or inline closure, not a wrapper or factory")
	}
	return nil
}

func validateClosure(pass *analysis.Pass, closure *ast.FuncLit) {
	parameters := map[types.Object]bool{}
	for _, list := range []*ast.FieldList{closure.Type.Params, closure.Type.Results} {
		if list == nil {
			continue
		}
		for _, field := range list.List {
			for _, name := range field.Names {
				if object := pass.TypesInfo.Defs[name]; object != nil {
					parameters[object] = true
				}
			}
		}
	}
	ast.Inspect(closure.Body, func(node ast.Node) bool {
		identifier, ok := node.(*ast.Ident)
		if !ok {
			return true
		}
		object := pass.TypesInfo.ObjectOf(identifier)
		variable, ok := object.(*types.Var)
		if !ok || variable.IsField() || parameters[variable] || variable.Pos() >= closure.Body.Pos() {
			return true
		}
		pass.Reportf(identifier.Pos(), "durable closure captures %s, pass workflow-relevant state through its explicit input instead", identifier.Name)
		return true
	})
}

// seedReaders returns the variables in body assigned a workflow.RandReader.
func seedReaders(pass *analysis.Pass, body *ast.BlockStmt) map[types.Object]bool {
	readers := map[types.Object]bool{}
	mark := func(names []*ast.Ident, values []ast.Expr) {
		if len(names) != len(values) {
			return
		}
		for index, value := range values {
			if call, ok := value.(*ast.CallExpr); ok && isSDKCall(pass, call, "RandReader") {
				if object := pass.TypesInfo.ObjectOf(names[index]); object != nil {
					readers[object] = true
				}
			}
		}
	}
	ast.Inspect(body, func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.AssignStmt:
			var names []*ast.Ident
			for _, left := range node.Lhs {
				identifier, _ := left.(*ast.Ident)
				names = append(names, identifier)
			}
			if !slices.Contains(names, nil) {
				mark(names, node.Rhs)
			}
		case *ast.ValueSpec:
			mark(node.Names, node.Values)
		}
		return true
	})
	return readers
}

// readsSeed reports whether call reads from workflow.RandReader: one of its
// arguments is a call to it or a variable assigned one, as in
// io.ReadFull(workflow.RandReader(ctx), buffer).
func readsSeed(pass *analysis.Pass, call *ast.CallExpr, readers map[types.Object]bool) bool {
	for _, argument := range call.Args {
		switch argument := argument.(type) {
		case *ast.CallExpr:
			if isSDKCall(pass, argument, "RandReader") {
				return true
			}
		case *ast.Ident:
			if readers[pass.TypesInfo.ObjectOf(argument)] {
				return true
			}
		}
	}
	return false
}

func isSDKCall(pass *analysis.Pass, call *ast.CallExpr, name string) bool {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != name {
		return false
	}
	function, ok := pass.TypesInfo.ObjectOf(selector.Sel).(*types.Func)
	return ok && function.Pkg() != nil && function.Pkg().Path() == workflowPackage
}

func isDurableOperation(pass *analysis.Pass, call *ast.CallExpr) bool {
	for _, name := range []string{"Step", "Background", "Map", "All", "Rollback", "Go"} {
		if isSDKCall(pass, call, name) {
			return true
		}
	}
	return false
}

func bannedCall(pass *analysis.Pass, call *ast.CallExpr) (string, bool) {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	function, ok := pass.TypesInfo.ObjectOf(selector.Sel).(*types.Func)
	if !ok || function.Pkg() == nil {
		return "", false
	}
	path, name := function.Pkg().Path(), function.Name()
	if path == "context" && (name == "WithCancel" || name == "WithCancelCause" || name == "WithTimeout" || name == "WithTimeoutCause" || name == "WithDeadline" || name == "WithDeadlineCause") {
		return path + "." + name, true
	}
	if path == "time" {
		switch name {
		case "Now", "Since", "Until", "Sleep", "After", "AfterFunc", "Tick", "NewTimer", "NewTicker":
			return path + "." + name, true
		}
	}
	if path == "os" || path == "io" || path == "net/http" || path == "database/sql" || path == "crypto/rand" || path == "math/rand" || path == "math/rand/v2" || strings.Contains(path, "uuid") {
		return path + "." + name, true
	}
	return "", false
}
