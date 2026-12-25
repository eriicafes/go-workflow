package flows

import (
	"context"

	"github.com/eriicafes/go-workflow"
)

type Order struct{ workflow.Struct[string] }

//use:workflow
func PlaceOrder(ctx context.Context, input Order) (string, error) { return "", nil }

//use:step
func Charge(ctx context.Context, amount int) (string, error) { return "", nil }

//use:step maxRetries=0
func Refund(ctx context.Context, amount int) (string, error) { return "", nil }

/* want `step function must be func\(context.Context, Input\) \(Output, error\)` */ //use:step
func Notify(ctx context.Context, amount int) error                                  { return nil }

/* want `workflow input must be a named package type` */       //use:workflow
func Unnamed(ctx context.Context, input []int) (string, error) { return "", nil }

/* want `Order must declare Workflow\(int\)` */                 //use:workflow
func WrongOutput(ctx context.Context, input Order) (int, error) { return 0, nil }

/* want `step option maxRetries must be a non-negative integer, not "-1"` */ //use:step maxRetries=-1
func Negative(ctx context.Context, amount int) (string, error)               { return "", nil }

/* want `unknown step option "timeout=5", the only option is maxRetries=N` */ //use:step timeout=5
func Timeout(ctx context.Context, amount int) (string, error)                 { return "", nil }

/* want `step option maxRetries is repeated` */                //use:step maxRetries=1 maxRetries=2
func Repeated(ctx context.Context, amount int) (string, error) { return "", nil }

/* want `//use:workflow takes no options` */                           //use:workflow maxRetries=1
func WorkflowOptions(ctx context.Context, input Order) (string, error) { return "", nil }

/* want `unknown directive //use:flow, use //use:workflow or //use:step` */ //use:flow
func Unknown(ctx context.Context, input Order) (string, error)              { return "", nil }

//use:step
/* want `Twice has more than one //use: directive` */        //use:workflow
func Twice(ctx context.Context, input Order) (string, error) { return "", nil }

type Service struct{}

/* want `//use: directive must mark a function, not a method` */     //use:step
func (Service) Send(ctx context.Context, amount int) (string, error) { return "", nil }

/* want `//use: directive must mark a non-generic function` */    //use:step
func Generic[T any](ctx context.Context, input T) (string, error) { return "", nil }

/* want `//use: directive must be in a function's doc comment` */ //use:step

var Floating = 1

// Undo is a compensation, which is a step like any other.
//
//use:step maxRetries=1
func Undo(ctx context.Context, amount int) (struct{}, error) { return struct{}{}, nil }

/* want `// use:step is a plain comment, not a directive; write //use:step with no space` */ // use:step
func Spaced(ctx context.Context, amount int) (string, error)                                 { return "", nil }

/* want `// use:workflow is a plain comment, not a directive; write //use:workflow with no space` */ //	use:workflow
func SpacedWorkflow(ctx context.Context, input Order) (string, error)                                { return "", nil }

// Not a directive: use:step mentioned in prose is left alone.
func Prose(ctx context.Context, amount int) (string, error) { return "", nil }
