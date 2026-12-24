package testingworld

import "testing"

func TestVectorJSONRoundTrips(t *testing.T) {
	for _, vector := range readWorldVectors(t) {
		t.Run(vector.Name, func(t *testing.T) {
			for index, entry := range vector.Script {
				call, err := vectorCall(entry.Call)
				if err != nil {
					t.Fatalf("[%d] call: %v", index, err)
				}
				checkVectorJSON(t, index, "call", entry.Call, call)
				result, err := vectorResult(entry.Result)
				if err != nil {
					t.Fatalf("[%d] result: %v", index, err)
				}
				checkVectorJSON(t, index, "result", entry.Result, result)
			}
		})
	}
}

// checkVectorJSON checks value converts back to the JSON it was read from.
func checkVectorJSON(t *testing.T, index int, label string, want, value any) {
	t.Helper()
	got, err := vectorJSON(value)
	if err != nil {
		t.Fatalf("[%d] %s back to JSON: %v", index, label, err)
	}
	if path, differs := vectorDiff(want, got, ""); differs {
		t.Fatalf("[%d] %s%s differs\nwant: %s\ngot:  %s", index, label, path, vectorText(want), vectorText(got))
	}
}
