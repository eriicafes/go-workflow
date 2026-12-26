package workflow

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

type frozenCart struct {
	Items []string `json:"items"`
}

type frozenItem struct {
	Cart Frozen[frozenCart] `json:"cart"`
	Item string             `json:"item"`
}

type plainItem struct {
	Cart frozenCart `json:"cart"`
	Item string     `json:"item"`
}

type frozenCartInput struct {
	Items  []string
	Freeze bool
}

func (frozenCartInput) Workflow(frozenCart) {}

func addFrozenItem(_ context.Context, in frozenItem) (Frozen[frozenCart], error) {
	cart := in.Cart.Value()
	cart.Items = append(slices.Clone(cart.Items), in.Item)
	return Freeze(cart), nil
}

func addPlainItem(_ context.Context, in plainItem) (frozenCart, error) {
	in.Cart.Items = append(slices.Clone(in.Cart.Items), in.Item)
	return in.Cart, nil
}

func fillCart(ctx context.Context, input frozenCartInput) (frozenCart, error) {
	if input.Freeze {
		cart := Freeze(frozenCart{})
		for _, item := range input.Items {
			var err error
			if cart, err = Step(ctx, addFrozenItem, frozenItem{Cart: cart, Item: item}); err != nil {
				return frozenCart{}, err
			}
		}
		return cart.Value(), nil
	}
	var cart frozenCart
	for _, item := range input.Items {
		var err error
		if cart, err = Step(ctx, addPlainItem, plainItem{Cart: cart, Item: item}); err != nil {
			return frozenCart{}, err
		}
	}
	return cart, nil
}

// Frozen values are wrapped for the core only in a step's arguments and
// result, and decode from the value itself.
func TestFrozenMarksOnlyStepValues(t *testing.T) {
	cart := Freeze(frozenCart{Items: []string{"a"}})
	plain, err := devalue.Marshal(cart)
	if err != nil || string(plain) != `[{"items":1},[2],"a"]` {
		t.Fatalf("plain = %s, %v", plain, err)
	}
	marked, err := devalue.MarshalContext(devalue.WithFrozenMarks(context.Background()), cart)
	if err != nil || string(marked) != `[["Frozen",1],{"items":2},[3],"a"]` {
		t.Fatalf("marked = %s, %v", marked, err)
	}
	var decoded Frozen[frozenCart]
	if err := devalue.Unmarshal(plain, &decoded); err != nil || !slices.Equal(decoded.Value().Items, []string{"a"}) {
		t.Fatalf("decoded = %+v, %v", decoded, err)
	}
}

// A frozen value passed from step to step is stored as state references,
// as the Workflow SDK stores frozen values; an unfrozen one is stored
// whole.
func TestFrozenStepValuesAreStoredAsStateReferences(t *testing.T) {
	registry := new(Registry)
	Register(registry, fillCart)
	RegisterStep(registry, addFrozenItem)
	RegisterStep(registry, addPlainItem)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(NewContext(context.Background(), NewClient(world)), 30*time.Second)
	defer cancel()
	items := []string{"a", "b", "c", "d"}
	for _, freeze := range []bool{true, false} {
		run, err := Start(ctx, frozenCartInput{Items: items, Freeze: freeze})
		if err != nil {
			t.Fatal(err)
		}
		cart, err := run.Value(ctx)
		if err != nil || !slices.Equal(cart.Items, items) {
			t.Fatalf("freeze %v: cart = %+v, %v", freeze, cart, err)
		}
		steps, err := world.StepsList(ctx, worlds.StepsListParams{RunID: worlds.RunID(run.ID())})
		if err != nil || len(steps.Data) != len(items) {
			t.Fatalf("freeze %v: steps = %d, %v", freeze, len(steps.Data), err)
		}
		for i, step := range steps.Data {
			if bytes.Contains(step.Input, []byte(devalue.FrozenTag)) || bytes.Contains(step.Output, []byte(devalue.FrozenTag)) {
				t.Fatalf("freeze %v: step %d keeps the frozen marks", freeze, i)
			}
			refs := strings.Contains(string(step.Output), "StateRefV1")
			if i > 0 {
				refs = refs && strings.Contains(string(step.Input), "StateRefV1")
			}
			if refs != freeze {
				t.Fatalf("freeze %v: step %d input %q output %q", freeze, i, step.Input, step.Output)
			}
		}
	}
}
