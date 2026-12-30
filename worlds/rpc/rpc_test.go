package rpc_test

import (
	"context"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/rpc"
)

func TestSpecListsAnOptionalMemberOnlyWithItsMethodAndFlag(t *testing.T) {
	all := worlds.Features{GetMany: true, CancelMany: true, EventsFeed: true}
	// A World with the methods and the flags lists each.
	features := rpc.SpecOf(batches{flagsOnly{features: all}}).Features
	if !features.GetMany || !features.CancelMany || !features.EventsFeed {
		t.Fatalf("features = %#v", features)
	}
	// A World with the methods and no flags lists none.
	features = rpc.SpecOf(batches{}).Features
	if features.GetMany || features.CancelMany || features.EventsFeed {
		t.Fatalf("features = %#v", features)
	}
	// A World with the flags and no methods lists none.
	features = rpc.SpecOf(flagsOnly{features: all}).Features
	if features.GetMany || features.CancelMany || features.EventsFeed {
		t.Fatalf("features = %#v", features)
	}
}

func TestSpecLeavesOutCapabilitiesTheRPCCannotCarry(t *testing.T) {
	capabilities := worlds.Capabilities{InBandFence: true, HookResumeDedup: true}
	declared := capabilities
	declared.Invoke, declared.ExperimentalQueueHold, declared.DynamicWorkflowCode, declared.ResolvedHookResume = true, true, true, true
	if got := rpc.SpecOf(flagsOnly{capabilities: declared}).Capabilities; got != capabilities {
		t.Fatalf("capabilities = %#v, want %#v", got, capabilities)
	}
}

// flagsOnly is a World with these features and capabilities. It has no other
// method of the optional members.
type flagsOnly struct {
	worlds.World
	features     worlds.Features
	capabilities worlds.Capabilities
}

func (w flagsOnly) Features() worlds.Features         { return w.features }
func (w flagsOnly) Capabilities() worlds.Capabilities { return w.capabilities }
func (flagsOnly) DeploymentID() string                { return "dpl_test" }
func (flagsOnly) Analytics() worlds.Analytics         { return nil }

// batches is a flagsOnly with the optional members' methods.
type batches struct{ flagsOnly }

func (batches) RunsGetMany(context.Context, worlds.RunsGetManyInput) ([]*worlds.Run, error) {
	return nil, nil
}

func (batches) RunsCancelMany(context.Context, worlds.RunsCancelManyInput) (worlds.RunsCancelManyResult, error) {
	return worlds.RunsCancelManyResult{}, nil
}

func (batches) EventsSubscribe(context.Context, worlds.RunID, uint64, func(worlds.Event), func(error)) func() {
	return func() {}
}
