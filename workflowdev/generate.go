package workflowdev

import (
	"context"
	"fmt"

	"github.com/eriicafes/go-dev"
	"github.com/eriicafes/go-workflow/internal/workflowgen"
)

// Generate runs workflowgen before every go-dev start or reload, so each
// package's workflow_gen.go registers the functions its //workflow:
// directives mark. Package patterns are relative to dev.Cmd.Dir. When
// packages are omitted, Generate scans `./...`.
//
// Add it before Check, so the analyzer sees the generated files. A generated
// file changes only when its package's directives do, which already reloads,
// so exclude workflow_gen.go from Watch, with a pattern that matches it in
// every directory:
//
//	dev.New(dev.Cmd{
//		Prepare:      dev.Hooks(workflowdev.Generate(), workflowdev.Check()),
//		Watch:        dev.Values("."),
//		WatchExclude: dev.Values("*workflow_gen.go"),
//	})
func Generate(packages ...string) dev.Hook {
	if len(packages) == 0 {
		packages = []string{"./..."}
	}
	return generator{packages: packages}
}

type generator struct {
	packages []string
}

func (generator generator) Prepare(ctx context.Context, config dev.Cmd) error {
	files, err := workflowgen.Generate(config.Dir, generator.packages...)
	if err == nil {
		_, err = workflowgen.Write(files)
	}
	if err != nil {
		return fmt.Errorf("workflowdev: generate workflow registration: %w", err)
	}
	return nil
}
