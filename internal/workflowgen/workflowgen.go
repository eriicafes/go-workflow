// Package workflowgen writes the registration of the functions marked with
// //workflow: directives: the code a user would otherwise write by hand with
// workflow.Use, workflow.UseStep and worlds.Runners. The workflowgen command
// runs it.
package workflowgen

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"go/ast"
	"go/format"
	"go/token"
	"go/types"
	pathpkg "path"
	"slices"
	"strconv"
	"strings"

	"github.com/eriicafes/go-workflow/internal/directive"
	"golang.org/x/tools/go/packages"
)

// Config says which packages to scan and what to write.
type Config struct {
	// Dir is the directory of the package the generated file belongs to.
	Dir string
	// WorkDir is the directory Patterns are resolved from, the current
	// directory when empty.
	WorkDir string
	// Patterns names the packages to scan, as go list takes them.
	Patterns []string
	// Func is the name of the generated function.
	Func string
}

// entry is a marked function to register.
type entry struct {
	kind       directive.Kind
	pkg        *packages.Package
	name       string
	maxRetries *int
}

// Generate returns the generated Go file: a function named config.Func that
// returns the worlds.RunnerSet of every marked function in the scanned
// packages, in the package in config.Dir. It returns an error listing every
// malformed directive and function that cannot be registered.
func Generate(config Config) ([]byte, error) {
	if !token.IsIdentifier(config.Func) {
		return nil, fmt.Errorf("workflowgen: %q is not a Go identifier", config.Func)
	}
	if len(config.Patterns) == 0 {
		return nil, errors.New("workflowgen: no packages to scan")
	}
	target, err := packages.Load(&packages.Config{Mode: packages.NeedName, Dir: config.Dir}, ".")
	if err != nil {
		return nil, fmt.Errorf("workflowgen: load output package: %w", err)
	}
	if len(target) != 1 || target[0].Name == "" {
		return nil, fmt.Errorf("workflowgen: %s holds no Go package", config.Dir)
	}
	output := target[0]
	mode := packages.NeedName | packages.NeedFiles | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo
	scanned, err := packages.Load(&packages.Config{Mode: mode, Dir: config.WorkDir}, config.Patterns...)
	if err != nil {
		return nil, fmt.Errorf("workflowgen: load packages: %w", err)
	}
	var problems []problem
	var entries []entry
	for _, pkg := range scanned {
		for _, loadErr := range pkg.Errors {
			problems = append(problems, problem{message: loadErr.Error()})
		}
		if len(pkg.Errors) > 0 {
			continue
		}
		for _, file := range pkg.Syntax {
			directives, errs := directive.File(file)
			for _, err := range errs {
				problems = append(problems, problem{pkg.Fset.Position(err.Pos), err.Message})
			}
			for _, marked := range directives {
				position := pkg.Fset.Position(marked.Pos)
				function, ok := pkg.TypesInfo.Defs[marked.Func.Name].(*types.Func)
				if !ok {
					continue
				}
				if message := directive.Check(marked.Kind, function); message != "" {
					problems = append(problems, problem{position, message})
					continue
				}
				if pkg.PkgPath != output.PkgPath && !ast.IsExported(function.Name()) {
					problems = append(problems, problem{position, fmt.Sprintf("%s must be exported to be registered from %s", function.Name(), output.PkgPath)})
					continue
				}
				entries = append(entries, entry{marked.Kind, pkg, function.Name(), marked.MaxRetries})
			}
		}
	}
	if len(problems) > 0 {
		slices.SortFunc(problems, func(a, b problem) int {
			return cmp.Or(cmp.Compare(a.position.Filename, b.position.Filename), cmp.Compare(a.position.Line, b.position.Line), cmp.Compare(a.position.Column, b.position.Column))
		})
		lines := make([]string, len(problems))
		for index, problem := range problems {
			lines[index] = problem.String()
		}
		return nil, errors.New(strings.Join(lines, "\n"))
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("workflowgen: no //workflow: directives in %s", strings.Join(config.Patterns, " "))
	}
	slices.SortFunc(entries, func(a, b entry) int {
		return cmp.Or(cmp.Compare(a.kind, b.kind), cmp.Compare(a.pkg.PkgPath, b.pkg.PkgPath), cmp.Compare(a.name, b.name))
	})
	return render(config, output, entries)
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

func render(config Config, output *packages.Package, entries []entry) ([]byte, error) {
	// Each scanned package other than the output package is imported by its
	// name, or by its name and a number when another import has that name.
	taken := map[string]bool{"workflow": true, "worlds": true, config.Func: true}
	qualifiers := map[string]string{}
	var paths []string
	for _, entry := range entries {
		if path := entry.pkg.PkgPath; path != output.PkgPath && !slices.Contains(paths, path) {
			paths = append(paths, path)
		}
	}
	slices.Sort(paths)
	var imports bytes.Buffer
	for _, path := range paths {
		name := packageName(entries, path)
		qualifier := name
		for number := 2; taken[qualifier]; number++ {
			qualifier = name + strconv.Itoa(number)
		}
		taken[qualifier] = true
		qualifiers[path] = qualifier
		if qualifier == name && pathpkg.Base(path) == name {
			fmt.Fprintf(&imports, "\t%q\n", path)
		} else {
			fmt.Fprintf(&imports, "\t%s %q\n", qualifier, path)
		}
	}

	var source bytes.Buffer
	source.WriteString("// Code generated by workflowgen. DO NOT EDIT.\n\n")
	fmt.Fprintf(&source, "package %s\n\n", output.Name)
	source.WriteString("import (\n\t\"github.com/eriicafes/go-workflow\"\n\t\"github.com/eriicafes/go-workflow/worlds\"\n")
	if imports.Len() > 0 {
		source.WriteString("\n")
		source.Write(imports.Bytes())
	}
	source.WriteString(")\n\n")
	fmt.Fprintf(&source, "// %s returns the runners of the workflows and steps marked with\n// //workflow: directives in %s.\n", config.Func, strings.Join(config.Patterns, ", "))
	fmt.Fprintf(&source, "func %s() worlds.RunnerSet {\n\treturn worlds.Runners(\n", config.Func)
	for _, entry := range entries {
		name := entry.name
		if qualifier, ok := qualifiers[entry.pkg.PkgPath]; ok {
			name = qualifier + "." + name
		}
		switch {
		case entry.kind == directive.Workflow:
			fmt.Fprintf(&source, "\t\tworkflow.Use(%s),\n", name)
		case entry.maxRetries == nil:
			fmt.Fprintf(&source, "\t\tworkflow.UseStep(%s),\n", name)
		default:
			fmt.Fprintf(&source, "\t\tworkflow.UseStep(%s, workflow.StepOptions{MaxRetries: %d}),\n", name, *entry.maxRetries)
		}
	}
	source.WriteString("\t)\n}\n")
	formatted, err := format.Source(source.Bytes())
	if err != nil {
		return nil, fmt.Errorf("workflowgen: format: %w", err)
	}
	return formatted, nil
}

func packageName(entries []entry, path string) string {
	for _, entry := range entries {
		if entry.pkg.PkgPath == path {
			return entry.pkg.Name
		}
	}
	return ""
}
