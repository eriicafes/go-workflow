package flows

import (
	"context"

	"github.com/eriicafes/go-workflow"
)

type Order struct{ workflow.Struct[string] }

//workflow:workflow
func PlaceOrder(ctx context.Context, input Order) (string, error) { return "", nil }

//workflow:step
func Charge(ctx context.Context, amount int) (string, error) { return "", nil }

/* want `Refund is not registered in workflow_gen.go, run workflowgen` */ //workflow:step maxRetries=0
func Refund(ctx context.Context, amount int) (string, error)              { return "", nil }

/* want `step function must be func\(context.Context, Input\) \(Output, error\)` */ //workflow:step
func Notify(ctx context.Context, amount int) error                                  { return nil }

/* want `workflow input must be a named package type` */       //workflow:workflow
func Unnamed(ctx context.Context, input []int) (string, error) { return "", nil }

/* want `Order must declare Workflow\(int\)` */                 //workflow:workflow
func WrongOutput(ctx context.Context, input Order) (int, error) { return 0, nil }

/* want `step option maxRetries must be a non-negative integer, not "-1"` */ //workflow:step maxRetries=-1
func Negative(ctx context.Context, amount int) (string, error)               { return "", nil }

/* want `unknown step option "timeout=5", the only option is maxRetries=N` */ //workflow:step timeout=5
func Timeout(ctx context.Context, amount int) (string, error)                 { return "", nil }

/* want `step option maxRetries is repeated` */                //workflow:step maxRetries=1 maxRetries=2
func Repeated(ctx context.Context, amount int) (string, error) { return "", nil }

/* want `//workflow:workflow takes no options` */                      //workflow:workflow maxRetries=1
func WorkflowOptions(ctx context.Context, input Order) (string, error) { return "", nil }

/* want `unknown workflow directive //workflow:flow, use //workflow:workflow, //workflow:step or //workflow:rollback` */ //workflow:flow
func Unknown(ctx context.Context, input Order) (string, error)                                                           { return "", nil }

//workflow:step
/* want `Twice has more than one workflow directive` */      //workflow:workflow
func Twice(ctx context.Context, input Order) (string, error) { return "", nil }

type Service struct{}

/* want `workflow directive must mark a function, not a method` */   //workflow:step
func (Service) Send(ctx context.Context, amount int) (string, error) { return "", nil }

/* want `workflow directive must mark a non-generic function` */  //workflow:step
func Generic[T any](ctx context.Context, input T) (string, error) { return "", nil }

/* want `workflow directive must be in a function's doc comment` */ //workflow:step

var Floating = 1

//workflow:rollback maxRetries=1
func Undo(ctx context.Context, amount int) error { return nil }

/* want `rollback function must be func\(context.Context, Input\) error` */ //workflow:rollback
func BadUndo(ctx context.Context, amount int) (string, error)               { return "", nil }
