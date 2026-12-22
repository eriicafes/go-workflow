// Package workflowgen generates the registration of the functions marked with
// //workflow: directives: a file for each package of a build that has them,
// whose init registers the package's workflows and steps in
// workflow.Registered, as workflow.Register and workflow.RegisterStep would by
// hand. The files are never written to the packages: Overlay writes them
// elsewhere, with the overlay file that go build -overlay reads to add them to
// one build. The workflow command and workflowdev build with it.
package workflowgen

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/format"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/eriicafes/go-workflow/internal/directive"
	"golang.org/x/tools/go/packages"
)

// FileName is the name of the generated file in each package's directory.
const FileName = "workflow_gen.go"

// OverlayFileName is the name of the overlay file Overlay writes.
const OverlayFileName = "overlay.json"

// workflowPath is the import path of the package generated files register
// with.
const workflowPath = "github.com/eriicafes/go-workflow"

// marker is the text a file with a directive holds.
const marker = "//workflow:"

// File is a generated file.
type File struct {
	// Path is the file's path in its package's directory, where the overlay
	// adds it.
	Path string
	// Package is the import path of the file's package.
	Package string
	// Name is the name of the file's package.
	Name string
	// Source is the file's content.
	Source []byte
}

// Entry is a marked function to register.
type Entry struct {
	// Kind is what the function is marked as.
	Kind directive.Kind
	// Name is the function's name.
	Name string
	// MaxRetries is the step's maxRetries option, nil when omitted.
	MaxRetries *int
	// Pos is the position of the function's directive.
	Pos token.Pos
}

// Config is how Generate loads packages.
type Config struct {
	// Dir is the directory patterns resolve from. Empty is the current
	// directory.
	Dir string
	// Tests includes the dependencies of the patterns' tests.
	Tests bool
	// BuildFlags are the go command flags that select files, such as -tags.
	BuildFlags []string
	// Env is the go command's environment, such as GOOS. Nil is the current
	// process's.
	Env []string
}

// Generate returns the registration file of every package that the packages
// patterns name build from, themselves and their dependencies, and that marks
// functions with //workflow: directives. It returns an error listing every
// malformed directive and function that cannot be registered.
func Generate(config Config, patterns ...string) ([]File, error) {
	if len(patterns) == 0 {
		patterns = []string{"."}
	}
	marked, problems, err := markedPackages(config, patterns)
	if err != nil {
		return nil, err
	}
	var files []File
	if len(marked) > 0 {
		mode := packages.NeedName | packages.NeedFiles | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo
		loaded, err := packages.Load(&packages.Config{Mode: mode, Dir: config.Dir, BuildFlags: config.BuildFlags, Env: config.Env}, marked...)
		if err != nil {
			return nil, fmt.Errorf("workflowgen: load packages: %w", err)
		}
		for _, pkg := range loaded {
			for _, loadErr := range pkg.Errors {
				problems = append(problems, problem{message: loadErr.Error()})
			}
			if len(pkg.Errors) > 0 || len(pkg.GoFiles) == 0 {
				continue
			}
			entries, errs := Entries(pkg.Fset, pkg.Syntax, pkg.TypesInfo)
			for _, err := range errs {
				problems = append(problems, problem{pkg.Fset.Position(err.Pos), err.Message})
			}
			if len(entries) > 0 {
				path := filepath.Join(filepath.Dir(pkg.GoFiles[0]), FileName)
				files = append(files, File{Path: path, Package: pkg.PkgPath, Name: pkg.Name, Source: Source(pkg.Name, func(name string) bool { return pkg.Types.Scope().Lookup(name) != nil }, entries)})
			}
		}
	}
	if len(problems) > 0 {
		slices.SortFunc(problems, func(a, b problem) int {
			return cmp.Or(cmp.Compare(a.position.Filename, b.position.Filename), cmp.Compare(a.position.Line, b.position.Line), cmp.Compare(a.position.Column, b.position.Column), cmp.Compare(a.message, b.message))
		})
		lines := make([]string, len(problems))
		for index, problem := range problems {
			lines[index] = problem.String()
		}
		return nil, errors.New(strings.Join(lines, "\n"))
	}
	slices.SortFunc(files, func(a, b File) int { return cmp.Compare(a.Path, b.Path) })
	return files, nil
}

// Overlay writes files to dir and the overlay file that adds each to its
// package's directory, and returns the overlay file's path, to pass to go
// build -overlay. It replaces what dir held.
func Overlay(dir string, files []File) (string, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("workflowgen: %w", err)
	}
	if err := os.RemoveAll(dir); err != nil {
		return "", fmt.Errorf("workflowgen: %w", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("workflowgen: %w", err)
	}
	overlay := struct {
		Replace map[string]string
	}{Replace: map[string]string{}}
	for index, file := range files {
		path := filepath.Join(dir, fmt.Sprintf("%d_%s", index, FileName))
		if err := os.WriteFile(path, file.Source, 0o644); err != nil {
			return "", fmt.Errorf("workflowgen: %w", err)
		}
		overlay.Replace[file.Path] = path
	}
	content, err := json.MarshalIndent(overlay, "", "  ")
	if err != nil {
		return "", fmt.Errorf("workflowgen: %w", err)
	}
	path := filepath.Join(dir, OverlayFileName)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		return "", fmt.Errorf("workflowgen: %w", err)
	}
	return path, nil
}

// Entries returns the functions marked in files that can be registered, and
// the errors of malformed directives and of marked functions that cannot.
// Test files are skipped: their functions are not part of the package the
// generated file registers from.
func Entries(fset *token.FileSet, files []*ast.File, info *types.Info) ([]Entry, []directive.Error) {
	var entries []Entry
	var errs []directive.Error
	for _, file := range files {
		if strings.HasSuffix(fset.Position(file.FileStart).Filename, "_test.go") {
			continue
		}
		directives, fileErrs := directive.File(file)
		errs = append(errs, fileErrs...)
		for _, marked := range directives {
			function, ok := info.Defs[marked.Func.Name].(*types.Func)
			if !ok {
				continue
			}
			if message := directive.Check(marked.Kind, function); message != "" {
				errs = append(errs, directive.Error{Pos: marked.Pos, Message: message})
				continue
			}
			entries = append(entries, Entry{marked.Kind, function.Name(), marked.MaxRetries, marked.Pos})
		}
	}
	slices.SortFunc(entries, func(a, b Entry) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Name, b.Name))
	})
	return entries, errs
}

// Source returns the generated file of the package named name: an init that
// registers entries in workflow.Registered. declared reports whether the
// package declares a name, which the file's own names then avoid.
func Source(name string, declared func(string) bool, entries []Entry) []byte {
	workflowName := freeName(declared, "workflow")
	var source bytes.Buffer
	source.WriteString("// Code generated by go-workflow. DO NOT EDIT.\n\n")
	fmt.Fprintf(&source, "package %s\n\n", name)
	if workflowName == "workflow" {
		fmt.Fprintf(&source, "import %q\n\n", workflowPath)
	} else {
		fmt.Fprintf(&source, "import %s %q\n\n", workflowName, workflowPath)
	}
	source.WriteString("func init() {\n")
	for _, entry := range entries {
		function := map[directive.Kind]string{directive.Workflow: "Register", directive.Step: "RegisterStep", directive.Rollback: "RegisterRollback"}[entry.Kind]
		if entry.MaxRetries == nil {
			fmt.Fprintf(&source, "\t%s.%s(nil, %s)\n", workflowName, function, entry.Name)
		} else {
			fmt.Fprintf(&source, "\t%s.%s(nil, %s, %s.StepOptions{MaxRetries: %d})\n", workflowName, function, entry.Name, workflowName, *entry.MaxRetries)
		}
	}
	source.WriteString("}\n")
	formatted, err := format.Source(source.Bytes())
	if err != nil {
		// Source only writes identifiers of declared functions.
		panic(fmt.Sprintf("workflowgen: format: %v", err))
	}
	return formatted
}

// markedPackages returns the import paths of the packages patterns build
// from whose files hold a directive. It reads their files without
// type-checking them, so only those packages are type-checked, and it
// reports a package that holds a file named FileName, which the overlay
// would replace.
func markedPackages(config Config, patterns []string) ([]string, []problem, error) {
	mode := packages.NeedName | packages.NeedFiles | packages.NeedModule | packages.NeedImports | packages.NeedDeps
	loaded, err := packages.Load(&packages.Config{Mode: mode, Dir: config.Dir, Tests: config.Tests, BuildFlags: config.BuildFlags, Env: config.Env}, patterns...)
	if err != nil {
		return nil, nil, fmt.Errorf("workflowgen: load packages: %w", err)
	}
	var marked []string
	var problems []problem
	seen := map[string]bool{}
	packages.Visit(loaded, nil, func(pkg *packages.Package) {
		for _, loadErr := range pkg.Errors {
			problems = append(problems, problem{message: loadErr.Error()})
		}
		// A test variant's files are its package's and the tests', which
		// register nothing.
		if pkg.ID != pkg.PkgPath || pkg.Module == nil || seen[pkg.PkgPath] {
			return
		}
		seen[pkg.PkgPath] = true
		has := false
		for _, path := range pkg.GoFiles {
			if filepath.Base(path) == FileName {
				problems = append(problems, problem{message: fmt.Sprintf("%s: remove it, workflow registration is added at build time", path)})
				return
			}
			content, err := os.ReadFile(path)
			if err != nil {
				problems = append(problems, problem{message: err.Error()})
				return
			}
			has = has || bytes.Contains(content, []byte(marker))
		}
		if has {
			marked = append(marked, pkg.PkgPath)
		}
	})
	slices.Sort(marked)
	return marked, problems, nil
}

// problem is a reason the packages cannot be registered.
type problem struct {
	position token.Position
	message  string
}

func (p problem) String() string {
	if !p.position.IsValid() {
		return p.message
	}
	return p.position.String() + ": " + p.message
}

func freeName(declared func(string) bool, name string) string {
	candidate := name
	for number := 2; declared(candidate); number++ {
		candidate = fmt.Sprintf("%s%d", name, number)
	}
	return candidate
}
