package worlds

import (
	"slices"
	"strings"
)

// Manifest lists an app's workflows and steps in the Workflow SDK's manifest
// shape, which the Workflow SDK web UI reads. Workflows and steps are keyed by
// the file or package that declares them, then by their short name.
type Manifest struct {
	Version   string                                 `cbor:"version" json:"version"`
	Workflows map[string]map[string]ManifestWorkflow `cbor:"workflows" json:"workflows"`
	Steps     map[string]map[string]ManifestStep     `cbor:"steps" json:"steps"`
}

// ManifestWorkflow is a workflow of a Manifest.
type ManifestWorkflow struct {
	WorkflowID string        `cbor:"workflowId" json:"workflowId"`
	Graph      ManifestGraph `cbor:"graph" json:"graph"`
}

// ManifestGraph is a workflow's graph of steps. A Go workflow's graph is not
// known before it runs, so RunnerManifest leaves it empty.
type ManifestGraph struct {
	Nodes []map[string]any `cbor:"nodes" json:"nodes"`
	Edges []map[string]any `cbor:"edges" json:"edges"`
}

// ManifestStep is a step of a Manifest.
type ManifestStep struct {
	StepID string `cbor:"stepId" json:"stepId"`
}

// RunnerManifest returns the Manifest of runners. A runner named
// "workflow//<package path>//<name>" or "step//<package path>//<name>" is
// listed under its package path and name, and any other under its whole
// name.
func RunnerManifest(runners RunnerSet) Manifest {
	manifest := Manifest{
		Version:   "1.0.0",
		Workflows: map[string]map[string]ManifestWorkflow{},
		Steps:     map[string]map[string]ManifestStep{},
	}
	names := slices.Sorted(func(yield func(string) bool) {
		for name := range runners {
			if !yield(name) {
				return
			}
		}
	})
	for _, name := range names {
		file, short := manifestKeys(name)
		if runners[name].IsStep() {
			if manifest.Steps[file] == nil {
				manifest.Steps[file] = map[string]ManifestStep{}
			}
			manifest.Steps[file][short] = ManifestStep{StepID: name}
			continue
		}
		if manifest.Workflows[file] == nil {
			manifest.Workflows[file] = map[string]ManifestWorkflow{}
		}
		manifest.Workflows[file][short] = ManifestWorkflow{
			WorkflowID: name,
			Graph:      ManifestGraph{Nodes: []map[string]any{}, Edges: []map[string]any{}},
		}
	}
	return manifest
}

func manifestKeys(name string) (file, short string) {
	parts := strings.Split(name, "//")
	if len(parts) < 3 {
		return name, name
	}
	return strings.Join(parts[1:len(parts)-1], "//"), parts[len(parts)-1]
}
