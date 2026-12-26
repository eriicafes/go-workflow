package runtime

import (
	"errors"
	"fmt"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// DurableSetAttributes changes the run's attributes. In workflow context it
// returns once the native core has applied the write, and in step context it
// makes the write at once. A change the native core refuses returns a
// FatalError.
func DurableSetAttributes(execution *Execution, inStep bool, changes []worlds.AttributeChange, allowReserved bool) error {
	command := &protocol.CommandSetAttributes{AllowReservedAttributes: allowReserved}
	for _, change := range changes {
		command.Changes = append(command.Changes, protocol.AttributeChange{Key: change.Key, Value: change.Value})
	}
	reply := execution.command(protocol.Command{SetAttributes: command})
	switch {
	case reply.Rejected != nil:
		return worlds.FatalError{Cause: errors.New(reply.Rejected.Message)}
	case inStep && reply.Call != nil:
		result := CallWorld(execution.ctx, execution.world, reply.Call.Call)
		if result.Err != nil {
			return fmt.Errorf("workflow: set attributes: %s", result.Err.Message)
		}
		return nil
	case !inStep && reply.AttributesScheduled != nil:
		id := reply.AttributesScheduled.AttributesID
		for !execution.Settled(id) {
			execution.Wait()
		}
		return nil
	}
	panic(execution.exit(deliveryError{cause: fmt.Errorf("%w: native core did not answer an attribute write", worlds.ErrInternal)}))
}
