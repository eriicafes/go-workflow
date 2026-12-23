package worlds_test

import (
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestDisplayNameIsTheFunctionsShortName(t *testing.T) {
	for name, want := range map[string]string{
		"workflow//example.com/app/flows//Order":              "Order",
		"step//example.com/app/flows//Publish.func1":          "Publish.func1",
		"step//example.com/app/flows//(*Report).publish":      "(*Report).publish",
		"workflow//./src/workflows/order//processOrder/inner": "inner",
		"plain": "plain",
	} {
		if got := worlds.DisplayName(name); got != want {
			t.Errorf("DisplayName(%q) = %q, want %q", name, got, want)
		}
	}
}
