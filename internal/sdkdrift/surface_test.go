package sdkdrift

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestInterfaceMembersReadsNamespacesAndMethods(t *testing.T) {
	source := `
export interface Other { skipped(): void; }
export interface Storage extends Base<string> {
  /** A comment with run: { fake(): void } in it. */
  runs: {
    get(id: string, params?: Params & { resolveData?: 'all' }): Promise<Run>;
    get(id: string): Promise<Run>;
    waitForTerminalStatus?: {
      (id: string): Promise<Run>;
    };
    list<T extends Params>(params?: T): Promise<Page<Run>>;
  };
  experimental_usage?: { getRun(runId: string): Promise<Usage> };
  describe?(run: Readonly<Record<string, unknown>>): Record<string, string | null> | null;
  hookRetention?: { active: boolean };
  handler: (message: unknown) => { done: boolean };
  specVersion: number;
}
`
	want := []string{
		"Storage.runs.get",
		"Storage.runs.get",
		"Storage.runs.waitForTerminalStatus",
		"Storage.runs.list",
		"Storage.experimental_usage.getRun",
		"Storage.describe",
		"Storage.hookRetention",
		"Storage.handler",
		"Storage.specVersion",
	}
	if got := InterfaceMembers(source, []string{"Storage"}); !slices.Equal(got, want) {
		t.Fatalf("InterfaceMembers = %q, want %q", got, want)
	}
}

func TestExportsReadsListsAndDeclarations(t *testing.T) {
	source := `
import '@workflow/core/runtime/world-init';
export type { A, B } from './types';
export { c, type D, e as f } from './c';
export * from './all';
// export { commented } from './x';
export async function g() {}
export const h = 1;
export class I {}
export default j;
`
	want := []string{"A", "B", "c", "D", "f", "g", "h", "I"}
	if got := Exports(source); !slices.Equal(got, want) {
		t.Fatalf("Exports = %q, want %q", got, want)
	}
}

func TestCheckSurfaceReportsWhatIsNotAccountedFor(t *testing.T) {
	names := []string{"mapped", "skipped", "unmapped", "missing", "twice"}
	mappings := []Mapping{
		{Name: "mapped", Go: "workflow.Start"},
		{Name: "skipped", Reason: "why"},
		{Name: "missing", Go: "workflow.Gone"},
		{Name: "gone", Go: "workflow.Start"},
		{Name: "twice", Go: "workflow.Start"},
		{Name: "twice", Reason: "again"},
	}
	report := CheckSurface(names, mappings, map[string]bool{"workflow.Start": true})
	if !slices.Equal(report.Unmapped, []string{"unmapped"}) {
		t.Errorf("unmapped = %v", report.Unmapped)
	}
	if len(report.Missing) != 1 || report.Missing[0].Name != "missing" {
		t.Errorf("missing = %v", report.Missing)
	}
	if len(report.Stale) != 1 || report.Stale[0].Name != "gone" {
		t.Errorf("stale = %v", report.Stale)
	}
	if len(report.Repeated) != 1 || report.Repeated[0].Reason != "again" {
		t.Errorf("repeated = %v", report.Repeated)
	}
}

func TestGoIdentifiersNamesMembersAndEmbeddedMethods(t *testing.T) {
	identifiers, err := GoIdentifiers(map[string]string{"worlds": filepath.Join("..", "..", "worlds"), "rpc": filepath.Join("..", "..", "worlds", "rpc"), "protocol": protocolDir(t)})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"worlds.World", "worlds.World.RunsGet", "worlds.Storage.EventsCreate", "worlds.Capabilities", "protocol.Capabilities.Locks", "rpc.NewServer", "worlds.SpecVersion"} {
		if !identifiers[name] {
			t.Errorf("%s not found", name)
		}
	}
	if identifiers["worlds.World.Nothing"] {
		t.Error("a member that does not exist was found")
	}
}

// TestSDKSurfaceIsAccountedFor checks each surface of the Workflow SDK's
// checkout, at the path SDK_DIR holds, against its mapping file and this
// repository's identifiers. Without a checkout it is skipped.
func TestSDKSurfaceIsAccountedFor(t *testing.T) {
	checkout := os.Getenv(WorkflowSDK.Env)
	if checkout == "" {
		t.Skipf("set %s to a checkout of %s to check the mirrored API", WorkflowSDK.Env, WorkflowSDK.Repository)
	}
	identifiers, err := GoIdentifiers(map[string]string{
		"workflow": filepath.Join("..", ".."),
		"worlds":   filepath.Join("..", "..", "worlds"),
		"worldkit": filepath.Join("..", "..", "worlds", "worldkit"),
		"rpc":      filepath.Join("..", "..", "worlds", "rpc"),
		"protocol": protocolDir(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, surface := range Surfaces {
		t.Run(surface.Name, func(t *testing.T) {
			names, err := surface.Names(checkout)
			if err != nil {
				t.Fatal(err)
			}
			if len(names) == 0 {
				t.Fatalf("no names found in %s", checkout)
			}
			mappings, err := ReadMappings(surface.Mappings)
			if err != nil {
				t.Fatal(err)
			}
			if report := CheckSurface(names, mappings, identifiers); !report.Empty() {
				t.Fatalf("%d SDK names checked:\n%s", len(names), report)
			}
		})
	}
}

// protocolDir returns the directory of the native core's protocol package,
// which declares the types worlds aliases, such as worlds.Capabilities.
func protocolDir(t *testing.T) string {
	t.Helper()
	output, err := exec.Command("go", "list", "-f", "{{.Dir}}", "github.com/eriicafes/workflow-sdk-native/go/protocol").Output()
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(output))
}
