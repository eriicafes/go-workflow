// Package workflowcheck provides Analyzer, a static analyzer that reports workflow functions
// that cannot replay deterministically and calls that misuse the workflow API.
// The workflowcheck command runs it with go vet, and workflowdev runs it before
// every go-dev start or reload.
package workflowcheck

import (
	"go/ast"
	"go/types"
	"slices"
	"strings"

	"github.com/eriicafes/go-workflow/internal/directive"
	"golang.org/x/tools/go/analysis"
)

const workflowPackage = "github.com/eriicafes/go-workflow"

// Analyzer checks that every function passed to workflow.Register is a named workflow function
// function or method whose input type is a workflow.
//
// In workflow functions, it reports operations that break replay, such as goroutines,
// select, ranging over maps, time.Now, and I/O or randomness outside steps,
// allowing calls that read from workflow.RandReader. It also reports stream
// access outside steps, steps that are not named functions or that capture
// variables instead of taking them as input, deferred compensations that
// check an error other than the workflow's named error result, malformed
// //use:workflow and //use:step directives or functions they cannot register,
// and directives written with a space after //, which are plain comments.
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
			checkCompensations(pass, declaration)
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

// checkDirectives reports malformed //use: directives, directives written
// as plain comments, and marked functions that cannot be registered.
func checkDirectives(pass *analysis.Pass) {
	for _, file := range pass.Files {
		directives, errs := directive.File(file)
		errs = append(errs, directive.Spaced(file)...)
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
	// perform step-only operations. Every other function literal in a workflow,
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
			if isStreamAccess(pass, node) {
				pass.Reportf(node.Pos(), "workflow stream access and webhook responses require a durable step")
			}
			if banned, ok := bannedCall(pass, node); ok && !readsSeed(pass, node, readers) {
				if strings.HasPrefix(banned, "context.With") {
					pass.Reportf(node.Pos(), "workflow body calls %s, use workflow.WithCancel/WithCancelCause and durable timers instead", banned)
				} else if banned == "time.Now" || banned == "time.Since" || banned == "time.Until" {
					pass.Reportf(node.Pos(), "workflow body calls %s, use workflow.Now instead", banned)
				} else if strings.HasPrefix(banned, "time.") {
					pass.Reportf(node.Pos(), "workflow body calls %s, use workflow.Sleep instead", banned)
				} else if strings.Contains(banned, "uuid") {
					pass.Reportf(node.Pos(), "workflow body calls %s, use workflow.RandomUUID instead", banned)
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

// checkCompensations reports deferred compensations of a workflow function that check an
// error other than the workflow's error result. Only a named result holds the
// error the workflow returns when its deferred functions run.
func checkCompensations(pass *analysis.Pass, fn *ast.FuncDecl) {
	var result types.Object
	if fields := fn.Type.Results.List; len(fields) > 0 {
		if names := fields[len(fields)-1].Names; len(names) > 0 && names[len(names)-1].Name != "_" {
			result = pass.TypesInfo.Defs[names[len(names)-1]]
		}
	}
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		statement, ok := node.(*ast.DeferStmt)
		if !ok {
			return true
		}
		deferred, ok := statement.Call.Fun.(*ast.FuncLit)
		if !ok {
			return true
		}
		ast.Inspect(deferred.Body, func(node ast.Node) bool {
			check, ok := node.(*ast.IfStmt)
			if !ok || !compensates(pass, check) {
				return true
			}
			checked := checkedErrors(pass, check.Cond)
			if len(checked) == 0 || slices.Contains(checked, result) {
				return true
			}
			if result == nil {
				pass.Reportf(check.Cond.Pos(), "deferred compensation checks %s, not the error the workflow returns; name the workflow's error result, as in (_ Output, err error), and check it", checked[0].Name())
			} else if checked[0].Name() == result.Name() {
				pass.Reportf(check.Cond.Pos(), "deferred compensation checks a shadowed %s, not the workflow's error result; check the result itself", result.Name())
			} else {
				pass.Reportf(check.Cond.Pos(), "deferred compensation checks %s, not the error the workflow returns; check the workflow's error result %s", checked[0].Name(), result.Name())
			}
			return true
		})
		return false
	})
}

// compensates reports whether a branch of check calls a durable operation.
func compensates(pass *analysis.Pass, check *ast.IfStmt) bool {
	found := false
	inspect := func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok && isDurableOperation(pass, call) {
			found = true
		}
		return !found
	}
	ast.Inspect(check.Body, inspect)
	if check.Else != nil {
		ast.Inspect(check.Else, inspect)
	}
	return found
}

// checkedErrors returns the error variables condition reads.
func checkedErrors(pass *analysis.Pass, condition ast.Expr) []types.Object {
	errorType := types.Universe.Lookup("error").Type()
	var checked []types.Object
	ast.Inspect(condition, func(node ast.Node) bool {
		identifier, ok := node.(*ast.Ident)
		if !ok {
			return true
		}
		variable, ok := pass.TypesInfo.Uses[identifier].(*types.Var)
		if ok && !variable.IsField() && types.Identical(variable.Type(), errorType) && !slices.Contains(checked, types.Object(variable)) {
			checked = append(checked, variable)
		}
		return true
	})
	return checked
}

// isSDKMethod reports whether call calls the method name of a type of the
// workflow package.
func isSDKMethod(pass *analysis.Pass, call *ast.CallExpr, name string) bool {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != name {
		return false
	}
	function, ok := pass.TypesInfo.ObjectOf(selector.Sel).(*types.Func)
	return ok && function.Pkg() != nil && function.Pkg().Path() == workflowPackage && function.Signature().Recv() != nil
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

// isStreamAccess reports whether call reads or writes a stream, or responds
// to a webhook, which only steps do. Workflow code gets a stream's writer
// with workflow.Writer and passes readers and writers on.
func isStreamAccess(pass *analysis.Pass, call *ast.CallExpr) bool {
	for _, name := range []string{"Reader", "NewStream", "Values"} {
		if isSDKCall(pass, call, name) {
			return true
		}
	}
	for _, name := range []string{"Writer", "Reader", "RespondWith"} {
		if isSDKMethod(pass, call, name) {
			return true
		}
	}
	return isStreamMethod(pass, call)
}

// isStreamMethod reports whether call calls a method of the workflow
// package's StreamReader or StreamWriter.
func isStreamMethod(pass *analysis.Pass, call *ast.CallExpr) bool {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	receiver := pass.TypesInfo.TypeOf(selector.X)
	named, ok := receiver.(*types.Named)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != workflowPackage {
		return false
	}
	switch named.Obj().Name() {
	case "StreamReader", "StreamWriter":
		return true
	}
	return false
}

// isSDKCall reports whether call calls the workflow package's function
// name, instantiated or not.
func isSDKCall(pass *analysis.Pass, call *ast.CallExpr, name string) bool {
	fun := call.Fun
	switch index := fun.(type) {
	case *ast.IndexExpr:
		fun = index.X
	case *ast.IndexListExpr:
		fun = index.X
	}
	selector, ok := fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != name {
		return false
	}
	function, ok := pass.TypesInfo.ObjectOf(selector.Sel).(*types.Func)
	return ok && function.Pkg() != nil && function.Pkg().Path() == workflowPackage
}

func isDurableOperation(pass *analysis.Pass, call *ast.CallExpr) bool {
	for _, name := range []string{"Step", "Background", "Map", "All", "Go"} {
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
	if path == "os" || path == "io" || path == "net/http" || path == "database/sql" || path == "crypto/rand" || path == "math/rand" || path == "math/rand/v2" || generatesUUID(path, name) {
		return path + "." + name, true
	}
	return "", false
}

// generatesUUID reports whether the function name of the package at path makes
// a UUID of the time or random bytes, as New, NewString and NewV7 do. Other
// functions of UUID packages, and those that hash a name, are deterministic.
func generatesUUID(path, name string) bool {
	if !strings.Contains(path, "uuid") || !strings.HasPrefix(name, "New") {
		return false
	}
	switch name {
	case "NewHash", "NewMD5", "NewSHA1", "NewV3", "NewV5":
		return false
	}
	return true
}
