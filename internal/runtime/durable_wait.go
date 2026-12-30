package runtime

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

	// DurableWaitResult is the timer DurableWait declared.
	DurableWaitResult struct {
		WaitID worlds.WaitID
		Err    error
	}
)

// DurableWait declares the next timer, due at options.DueAt.
func DurableWait(options DurableWaitOptions) DurableWaitResult {
	execution := options.Execution
	if err := execution.LeaseLost(); err != nil {
		return DurableWaitResult{Err: err}
	}
	reply := execution.command(protocol.Command{Sleep: &protocol.CommandSleep{Until: timestampOf(options.DueAt)}})
	if reply.Rejected != nil {
		return DurableWaitResult{Err: worlds.FatalError{Cause: fmt.Errorf("%s", reply.Rejected.Message)}}
	}
	if reply.WaitScheduled == nil {
		panic(execution.exit(deliveryError{cause: fmt.Errorf("%w: native core scheduled no wait", worlds.ErrInternal)}))
	}
	return DurableWaitResult{WaitID: worlds.WaitID(reply.WaitScheduled.CorrelationID)}
}
