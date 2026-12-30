// Package directive parses the //use:workflow and //use:step comments that
// mark functions for workflowgen, and checks the functions they mark. The generator and the
// workflowcheck analyzer share it, so both accept the same directives.
package directive

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"regexp"
	"strconv"
	"strings"
)

// Prefix starts every directive.
const Prefix = "//use:"

// Kind is what a directive marks a function as.
type Kind int

const (
	// Workflow marks a workflow function, registered with workflow.Register.
	Workflow Kind = iota
	// Step marks a step function, registered with workflow.RegisterStep.
	Step
)

// Directive is a parsed directive on a function declaration.
type Directive struct {
	// Kind is what the directive marks the function as.
	Kind Kind
	// Pos is the position of the directive comment.
	Pos token.Pos
	// Func is the marked function.
	Func *ast.FuncDecl
	// MaxRetries is the step's maxRetries option, nil when omitted.
	MaxRetries *int
}

// Error is a malformed or misplaced directive.
type Error struct {
	// Pos is the position the error is reported at.
	Pos token.Pos
	// Message describes the error.
	Message string
}

// File returns the directives on the function declarations of file and the
// errors of malformed or misplaced ones.
func File(file *ast.File) ([]Directive, []Error) {
	var directives []Directive
	var errs []Error
	placed := map[*ast.Comment]bool{}
	for _, declaration := range file.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if !ok || function.Doc == nil {
			continue
		}
		var found []Directive
		for _, comment := range function.Doc.List {
			if !strings.HasPrefix(comment.Text, Prefix) {
				continue
			}
			placed[comment] = true
			directive, err := parse(comment)
			if err != nil {
				errs = append(errs, *err)
				continue
			}
			directive.Func = function
			found = append(found, directive)
		}
		if len(found) > 1 {
			errs = append(errs, Error{found[1].Pos, fmt.Sprintf("%s has more than one //use: directive", function.Name.Name)})
			continue
		}
		if len(found) == 0 {
			continue
		}
		switch {
		case function.Recv != nil:
			errs = append(errs, Error{found[0].Pos, "//use: directive must mark a function, not a method"})
		case function.Type.TypeParams != nil:
			errs = append(errs, Error{found[0].Pos, "//use: directive must mark a non-generic function"})
		default:
			directives = append(directives, found[0])
		}
	}
	for _, group := range file.Comments {
		for _, comment := range group.List {
			if strings.HasPrefix(comment.Text, Prefix) && !placed[comment] {
				errs = append(errs, Error{comment.Pos(), "//use: directive must be in a function's doc comment"})
			}
		}
	}
	return directives, errs
}

// spaced matches a comment that reads as a directive with a space after
// its //, which Go keeps as a plain comment.
var spaced = regexp.MustCompile(`^//\s+use:(workflow|step)\b`)

// Spaced returns an error for each comment of file written as a directive
// with a space after its //, such as // use:step, which marks nothing.
func Spaced(file *ast.File) []Error {
	var errs []Error
	for _, group := range file.Comments {
		for _, comment := range group.List {
			if match := spaced.FindStringSubmatch(comment.Text); match != nil {
				errs = append(errs, Error{comment.Pos(), fmt.Sprintf("// use:%s is a plain comment, not a directive; write //use:%s with no space", match[1], match[1])})
			}
		}
	}
	return errs
}

func parse(comment *ast.Comment) (Directive, *Error) {
	fields := strings.Fields(strings.TrimPrefix(comment.Text, Prefix))
	fail := func(format string, args ...any) (Directive, *Error) {
		return Directive{}, &Error{comment.Pos(), fmt.Sprintf(format, args...)}
	}
	if len(fields) == 0 {
		return fail("directive must be //use:workflow or //use:step")
	}
	directive := Directive{Pos: comment.Pos()}
	switch fields[0] {
	case "workflow":
		directive.Kind = Workflow
		if len(fields) > 1 {
			return fail("//use:workflow takes no options")
		}
		return directive, nil
	case "step":
		directive.Kind = Step
	default:
		return fail("unknown directive //use:%s, use //use:workflow or //use:step", fields[0])
	}
	for _, option := range fields[1:] {
		name, value, ok := strings.Cut(option, "=")
		if !ok || name != "maxRetries" {
			return fail("unknown %s option %q, the only option is maxRetries=N", fields[0], option)
		}
		if directive.MaxRetries != nil {
			return fail("%s option maxRetries is repeated", fields[0])
		}
		retries, err := strconv.Atoi(value)
		if err != nil || retries < 0 || strings.HasPrefix(value, "+") {
			return fail("%s option maxRetries must be a non-negative integer, not %q", fields[0], value)
		}
		directive.MaxRetries = &retries
	}
	return directive, nil
}

// Check returns why function cannot be registered as kind, or "" when it can.
func Check(kind Kind, function *types.Func) string {
	signature, _ := function.Type().(*types.Signature)
	if kind == Step {
		if !isStepSignature(signature) {
			return "step function must be func(context.Context, Input) (Output, error)"
		}
		return ""
	}
	if !isStepSignature(signature) {
		return "workflow function must be func(context.Context, NamedInput) (Output, error)"
	}
	input, output := signature.Params().At(1).Type(), signature.Results().At(0).Type()
	if named, ok := input.(*types.Named); !ok || named.Obj().Pkg() == nil {
		return "workflow input must be a named package type"
	}
	selection := types.NewMethodSet(input).Lookup(nil, "Workflow")
	if selection == nil {
		return fmt.Sprintf("%s must declare Workflow(%s)", input, output)
	}
	method, ok := selection.Obj().Type().(*types.Signature)
	if !ok || method.Params().Len() != 1 || !types.Identical(method.Params().At(0).Type(), output) || method.Results().Len() != 0 {
		return fmt.Sprintf("%s must declare Workflow(%s)", input, output)
	}
	return ""
}

func isStepSignature(signature *types.Signature) bool {
	if signature == nil || signature.Variadic() || signature.Params().Len() != 2 || signature.Results().Len() != 2 || !takesContext(signature) {
		return false
	}
	return types.Identical(signature.Results().At(1).Type(), types.Universe.Lookup("error").Type())
}

func takesContext(signature *types.Signature) bool {
	context, ok := signature.Params().At(0).Type().(*types.Named)
	return ok && context.Obj().Pkg() != nil && context.Obj().Pkg().Path() == "context" && context.Obj().Name() == "Context"
}
