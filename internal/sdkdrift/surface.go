package sdkdrift

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Surface is a part of the Workflow SDK's public API that go-workflow
// mirrors: the members of its World interfaces, or the exports of a module.
// Each of its names is mapped to the Go identifier that mirrors it, or
// skipped with a reason, in its mapping file.
type Surface struct {
	// Name labels the surface in reports.
	Name string
	// Files are the SDK's source files, relative to its checkout, that
	// declare it.
	Files []string
	// Interfaces, when set, are the interfaces whose members the surface
	// holds. Otherwise it holds the files' exports.
	Interfaces []string
	// Mappings is the surface's mapping file, in this package.
	Mappings string
}

// Surfaces are the parts of the SDK's API go-workflow mirrors.
var Surfaces = []Surface{
	{
		Name:       "World interface",
		Files:      []string{"packages/world/src/interfaces.ts", "packages/world/src/queue.ts"},
		Interfaces: []string{"World", "Storage", "Streamer", "Queue", "StreamWriteSession", "WorldCapabilities"},
		Mappings:   "surface-world.txt",
	},
	{
		Name:     "workflow exports",
		Files:    []string{"packages/core/src/index.ts", "packages/workflow/src/stdlib.ts"},
		Mappings: "surface-workflow.txt",
	},
	{
		Name:     "workflow/api exports",
		Files:    []string{"packages/workflow/src/api.ts"},
		Mappings: "surface-api.txt",
	},
	{
		Name:     "workflow/runtime exports",
		Files:    []string{"packages/workflow/src/runtime.ts"},
		Mappings: "surface-runtime.txt",
	},
}

// Names returns the surface's names in the checkout at root: each
// interface member as "<Interface>.<member>", with "<namespace>.<member>"
// for the members of an object such as Storage's runs, or each export.
func (surface Surface) Names(root string) ([]string, error) {
	var names []string
	for _, file := range surface.Files {
		source, err := os.ReadFile(filepath.Join(root, file))
		if err != nil {
			return nil, err
		}
		if surface.Interfaces != nil {
			names = append(names, InterfaceMembers(string(source), surface.Interfaces)...)
		} else {
			names = append(names, Exports(string(source))...)
		}
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

// Mapping is an entry of a mapping file: an SDK name and the Go identifier
// that mirrors it, or the reason none does.
type Mapping struct {
	Name string
	// Go is "<package>.<identifier>", with ".<member>" for a method, field
	// or interface method, where package is workflow, worlds or worldkit.
	Go     string
	Reason string
	// File is the file the mapping is written in.
	File string
	// Line is the line the mapping is written on.
	Line int
}

// ReadMappings reads a mapping file: one name per line, "<name> = <Go
// identifier>" or "<name> -- <reason>", with blank lines and lines starting
// with # ignored.
func ReadMappings(path string) ([]Mapping, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var mappings []Mapping
	for index, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		mapping := Mapping{File: filepath.Base(path), Line: index + 1}
		if name, reason, ok := strings.Cut(line, " -- "); ok && strings.TrimSpace(reason) != "" {
			mapping.Name, mapping.Reason = strings.TrimSpace(name), strings.TrimSpace(reason)
		} else if name, target, ok := strings.Cut(line, " = "); ok && strings.TrimSpace(target) != "" {
			mapping.Name, mapping.Go = strings.TrimSpace(name), strings.TrimSpace(target)
		} else {
			return nil, fmt.Errorf("%s:%d: a mapping is \"<name> = <Go identifier>\" or \"<name> -- <reason>\"", path, index+1)
		}
		mappings = append(mappings, mapping)
	}
	return mappings, nil
}

// SurfaceReport is what CheckSurface found wrong. It is empty when every
// name is accounted for.
type SurfaceReport struct {
	// Unmapped are SDK names with no mapping.
	Unmapped []string
	// Stale are mappings of names the SDK no longer has, and Missing are
	// mappings to Go identifiers that do not exist.
	Stale, Missing []Mapping
	// Repeated are mappings of a name mapped earlier.
	Repeated []Mapping
}

// Empty reports whether the check found nothing wrong.
func (r SurfaceReport) Empty() bool {
	return len(r.Unmapped) == 0 && len(r.Stale) == 0 && len(r.Missing) == 0 && len(r.Repeated) == 0
}

func (r SurfaceReport) String() string {
	var b strings.Builder
	section := func(title string, lines []string) {
		if len(lines) == 0 {
			return
		}
		fmt.Fprintf(&b, "%s (%d):\n", title, len(lines))
		for _, line := range lines {
			fmt.Fprintf(&b, "  %s\n", line)
		}
	}
	located := func(mappings []Mapping, describe func(Mapping) string) []string {
		out := make([]string, len(mappings))
		for i, mapping := range mappings {
			out[i] = fmt.Sprintf("%s:%d: %s", mapping.File, mapping.Line, describe(mapping))
		}
		return out
	}
	section("SDK names neither mapped nor skipped", r.Unmapped)
	section("mappings of names the SDK does not have", located(r.Stale, func(m Mapping) string { return m.Name }))
	section("mappings to Go identifiers that do not exist", located(r.Missing, func(m Mapping) string { return m.Name + " = " + m.Go }))
	section("names mapped twice", located(r.Repeated, func(m Mapping) string { return m.Name }))
	return b.String()
}

// CheckSurface compares an SDK surface's names with its mappings, and the
// mappings' Go identifiers with goIdentifiers.
func CheckSurface(names []string, mappings []Mapping, goIdentifiers map[string]bool) SurfaceReport {
	var report SurfaceReport
	known := make(map[string]bool, len(names))
	for _, name := range names {
		known[name] = true
	}
	mapped := map[string]bool{}
	for _, mapping := range mappings {
		switch {
		case mapped[mapping.Name]:
			report.Repeated = append(report.Repeated, mapping)
		case !known[mapping.Name]:
			report.Stale = append(report.Stale, mapping)
		case mapping.Go != "" && !goIdentifiers[mapping.Go]:
			report.Missing = append(report.Missing, mapping)
		}
		mapped[mapping.Name] = true
	}
	for _, name := range names {
		if !mapped[name] {
			report.Unmapped = append(report.Unmapped, name)
		}
	}
	return report
}

// GoIdentifiers returns the exported identifiers of the Go packages in
// dirs, a map from each package's name to its directory, as
// "<package>.<identifier>", and their methods, struct fields and interface
// methods, an interface's embedded ones included, as
// "<package>.<identifier>.<member>".
func GoIdentifiers(dirs map[string]string) (map[string]bool, error) {
	identifiers := map[string]bool{}
	for name, dir := range dirs {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			return nil, err
		}
		fset := token.NewFileSet()
		embeds := map[string][]string{}
		members := map[string][]string{}
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return nil, err
			}
			for _, decl := range file.Decls {
				switch decl := decl.(type) {
				case *ast.FuncDecl:
					if decl.Recv == nil {
						identifiers[name+"."+decl.Name.Name] = true
					} else if receiver := receiverName(decl.Recv.List[0].Type); receiver != "" {
						members[receiver] = append(members[receiver], decl.Name.Name)
					}
				case *ast.GenDecl:
					for _, spec := range decl.Specs {
						switch spec := spec.(type) {
						case *ast.TypeSpec:
							identifiers[name+"."+spec.Name.Name] = true
							typeMembers(spec, members, embeds)
						case *ast.ValueSpec:
							for _, ident := range spec.Names {
								identifiers[name+"."+ident.Name] = true
							}
						}
					}
				}
			}
		}
		var collect func(typeName string, seen map[string]bool) []string
		collect = func(typeName string, seen map[string]bool) []string {
			if seen[typeName] {
				return nil
			}
			seen[typeName] = true
			all := slices.Clone(members[typeName])
			for _, embedded := range embeds[typeName] {
				all = append(all, collect(embedded, seen)...)
			}
			return all
		}
		for typeName := range members {
			for _, member := range collect(typeName, map[string]bool{}) {
				identifiers[name+"."+typeName+"."+member] = true
			}
		}
		for typeName := range embeds {
			for _, member := range collect(typeName, map[string]bool{}) {
				identifiers[name+"."+typeName+"."+member] = true
			}
		}
	}
	return identifiers, nil
}

// typeMembers records the fields or interface methods of spec in members,
// and the types it embeds from its own package in embeds.
func typeMembers(spec *ast.TypeSpec, members, embeds map[string][]string) {
	var fields *ast.FieldList
	switch typ := spec.Type.(type) {
	case *ast.StructType:
		fields = typ.Fields
	case *ast.InterfaceType:
		fields = typ.Methods
	default:
		return
	}
	for _, field := range fields.List {
		if len(field.Names) == 0 {
			if embedded := receiverName(field.Type); embedded != "" {
				embeds[spec.Name.Name] = append(embeds[spec.Name.Name], embedded)
			}
			continue
		}
		for _, ident := range field.Names {
			members[spec.Name.Name] = append(members[spec.Name.Name], ident.Name)
		}
	}
}

// receiverName returns the name of the type expr names, without a pointer
// or type parameters, or "" for a type of another package.
func receiverName(expr ast.Expr) string {
	switch expr := expr.(type) {
	case *ast.StarExpr:
		return receiverName(expr.X)
	case *ast.IndexExpr:
		return receiverName(expr.X)
	case *ast.IndexListExpr:
		return receiverName(expr.X)
	case *ast.Ident:
		return expr.Name
	}
	return ""
}

// InterfaceMembers returns the members of the interfaces names lists that
// source declares, as "<Interface>.<member>". A member whose type is an
// object with methods, such as Storage's runs, gives its methods as
// "<Interface>.<member>.<method>" instead.
func InterfaceMembers(source string, names []string) []string {
	var members []string
	s := scanner{src: source}
	for s.pos < len(s.src) {
		if s.skipCommentOrString() {
			continue
		}
		if !strings.HasPrefix(s.src[s.pos:], "export interface ") {
			s.pos++
			continue
		}
		s.pos += len("export interface ")
		name := s.ident()
		// Its body follows any type parameters and extends clause.
		for s.pos < len(s.src) && s.src[s.pos] != '{' {
			s.pos++
		}
		if !slices.Contains(names, name) {
			continue
		}
		s.pos++
		for _, member := range s.objectMembers() {
			members = append(members, name+"."+member.name)
		}
	}
	return members
}

// member is a member of an object type: its name, and whether it is a
// method.
type member struct {
	name   string
	method bool
}

// objectMembers reads the members of the object type whose opening brace
// was just read, up to and past its closing brace. A member whose type is
// an object with methods gives them as "<member>.<method>".
func (s *scanner) objectMembers() []member {
	var members []member
	for {
		s.spaceAndComments()
		if s.pos >= len(s.src) {
			return members
		}
		switch c := s.src[s.pos]; {
		case c == '}':
			s.pos++
			return members
		case c == ';' || c == ',':
			s.pos++
			continue
		case !isIdentStart(c):
			// A call signature or index signature, kept to its end.
			s.skipMember()
			continue
		}
		name := s.ident()
		s.spaceAndComments()
		if s.pos < len(s.src) && s.src[s.pos] == '?' {
			s.pos++
		}
		s.spaceAndComments()
		if s.pos >= len(s.src) {
			return members
		}
		if s.src[s.pos] == '(' || s.src[s.pos] == '<' {
			members = append(members, member{name: name, method: true})
			s.skipMember()
			continue
		}
		if s.src[s.pos] == ':' {
			s.pos++
			s.spaceAndComments()
			if s.pos < len(s.src) && s.src[s.pos] == '{' {
				s.pos++
				nested := s.objectMembers()
				if slices.ContainsFunc(nested, func(m member) bool { return m.method }) {
					for _, inner := range nested {
						members = append(members, member{name: name + "." + inner.name, method: inner.method})
					}
				} else {
					members = append(members, member{name: name})
				}
				s.skipMember()
				continue
			}
		}
		members = append(members, member{name: name})
		s.skipMember()
	}
}

// skipMember skips to the end of the member at pos: past its ; or , or to
// the closing brace of its object, with parentheses, brackets, braces and
// type arguments balanced.
func (s *scanner) skipMember() {
	open := 0
	for s.pos < len(s.src) {
		if s.skipCommentOrString() {
			continue
		}
		switch s.src[s.pos] {
		case '(', '[', '{', '<':
			open++
		case ')', ']':
			open--
		case '>':
			// The arrow of a function type closes nothing.
			if s.pos == 0 || s.src[s.pos-1] != '=' {
				open--
			}
		case '}':
			if open == 0 {
				return
			}
			open--
		case ';', ',':
			if open == 0 {
				s.pos++
				return
			}
		}
		s.pos++
	}
}

// Exports returns the names a module's source exports: from export lists,
// with or without from, and from export declarations. A type export is
// named like any other. Re-exports of a whole module are not read.
func Exports(source string) []string {
	var names []string
	s := scanner{src: source}
	for s.pos < len(s.src) {
		if s.skipCommentOrString() {
			continue
		}
		if !strings.HasPrefix(s.src[s.pos:], "export") || s.pos > 0 && isIdentPart(s.src[s.pos-1]) {
			s.pos++
			continue
		}
		s.pos += len("export")
		s.spaceAndComments()
		if s.pos < len(s.src) && isIdentStart(s.src[s.pos]) {
			if word := s.peekIdent(); word == "type" {
				s.ident()
				s.spaceAndComments()
			}
		}
		if s.pos >= len(s.src) {
			break
		}
		if s.src[s.pos] == '{' {
			s.pos++
			for {
				s.spaceAndComments()
				if s.pos >= len(s.src) || s.src[s.pos] == '}' {
					s.pos++
					break
				}
				if s.src[s.pos] == ',' {
					s.pos++
					continue
				}
				name := s.ident()
				s.spaceAndComments()
				if name == "type" && s.pos < len(s.src) && isIdentStart(s.src[s.pos]) {
					name = s.ident()
					s.spaceAndComments()
				}
				if strings.HasPrefix(s.src[s.pos:], "as ") {
					s.pos += len("as ")
					s.spaceAndComments()
					name = s.ident()
				}
				if name == "" {
					s.pos++
					continue
				}
				names = append(names, name)
			}
			continue
		}
		// A declaration: the name follows its keywords.
		for {
			word := s.ident()
			s.spaceAndComments()
			switch word {
			case "async", "function", "const", "let", "var", "class", "interface", "type", "enum", "declare", "abstract":
				if s.pos < len(s.src) && s.src[s.pos] == '*' {
					s.pos++
					s.spaceAndComments()
				}
				continue
			case "", "default":
			default:
				names = append(names, word)
			}
			break
		}
	}
	return names
}

// ident reads the identifier at pos, or returns "" when there is none.
func (s *scanner) ident() string {
	start := s.pos
	for s.pos < len(s.src) && isIdentPart(s.src[s.pos]) {
		s.pos++
	}
	return s.src[start:s.pos]
}

// peekIdent returns the identifier at pos without reading it.
func (s *scanner) peekIdent() string {
	end := s.pos
	for end < len(s.src) && isIdentPart(s.src[end]) {
		end++
	}
	return s.src[s.pos:end]
}

// spaceAndComments skips white space and comments.
func (s *scanner) spaceAndComments() {
	for {
		s.space()
		if s.pos+1 < len(s.src) && s.src[s.pos] == '/' && (s.src[s.pos+1] == '/' || s.src[s.pos+1] == '*') {
			s.skipCommentOrString()
			continue
		}
		return
	}
}
