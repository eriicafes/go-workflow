package worlds

import (
	"maps"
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
// known before it runs, so Functions.Manifest leaves it empty.
type ManifestGraph struct {
	Nodes []map[string]any `cbor:"nodes" json:"nodes"`
	Edges []map[string]any `cbor:"edges" json:"edges"`
}

// ManifestStep is a step of a Manifest.
type ManifestStep struct {
	StepID string `cbor:"stepId" json:"stepId"`
}

// Manifest returns the Manifest of f. A function named
// "workflow//<package path>//<name>" or "step//<package path>//<name>" is
// listed under its package path and name, and any other under its whole
// name.
func (f Functions) Manifest() Manifest {
	manifest := Manifest{
		Version:   "1.0.0",
		Workflows: map[string]map[string]ManifestWorkflow{},
		Steps:     map[string]map[string]ManifestStep{},
	}
	for _, name := range slices.Sorted(maps.Keys(f.Workflows)) {
		file, short := manifestKeys(name)
		if manifest.Workflows[file] == nil {
			manifest.Workflows[file] = map[string]ManifestWorkflow{}
		}
		manifest.Workflows[file][short] = ManifestWorkflow{
			WorkflowID: name,
			Graph:      ManifestGraph{Nodes: []map[string]any{}, Edges: []map[string]any{}},
		}
	}
	for _, name := range slices.Sorted(maps.Keys(f.Steps)) {
		file, short := manifestKeys(name)
		if manifest.Steps[file] == nil {
			manifest.Steps[file] = map[string]ManifestStep{}
		}
		manifest.Steps[file][short] = ManifestStep{StepID: name}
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
