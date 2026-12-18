package core

import (
	"fmt"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

type (
	// DurableWaitOptions holds the arguments to DurableWait.
	DurableWaitOptions struct {
		Execution *Execution
		DueAt     time.Time
	}

	// DurableWaitResult is a declared timer: its ID, which settles when its
	// job is applied.
	DurableWaitResult struct {
		WaitID worlds.WaitID
		Err    error
	}
)

// DurableWait declares the next timer, due at options.DueAt.
func DurableWait(options DurableWaitOptions) DurableWaitResult {
	execution := options.Execution
	reply := execution.command(protocol.Command{Sleep: &protocol.CommandSleep{Until: timestampOf(options.DueAt)}})
	if reply.Rejected != nil {
		return DurableWaitResult{Err: worlds.FatalError{Cause: fmt.Errorf("%s", reply.Rejected.Message)}}
	}
	if reply.WaitScheduled == nil {
		panic(execution.exit(deliveryError{cause: fmt.Errorf("workflow: the core did not schedule a wait")}))
	}
	return DurableWaitResult{WaitID: worlds.WaitID(reply.WaitScheduled.WaitID)}
}
