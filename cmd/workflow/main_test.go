package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestParseGoArgs(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		want goArgs
	}{
		{"build", []string{"-o", "bin/worker", "-tags", "prod", "./cmd/worker"}, goArgs{packages: []string{"./cmd/worker"}, buildFlags: []string{"-tags=prod"}}},
		{"test", []string{"-run", "TestX", "./...", "-count=1", "-args", "./ignored"}, goArgs{packages: []string{"./..."}, tests: true}},
		{"run", []string{"-C", "app", "./cmd/app", "./not-a-package", "-v"}, goArgs{packages: []string{"./cmd/app"}, dir: "app"}},
		{"run", []string{"main.go", "jobs.go", "serve"}, goArgs{packages: []string{"main.go", "jobs.go"}}},
		{"vet", []string{"-overlay=x.json", "./..."}, goArgs{packages: []string{"./..."}, tests: true, overlay: true}},
	} {
		if got := parseGoArgs(test.name, test.args); !reflect.DeepEqual(got, test.want) {
			t.Errorf("parseGoArgs(%s, %q) = %+v, want %+v", test.name, test.args, got, test.want)
		}
	}
}

func TestRunBuildsWithTheRegistration(t *testing.T) {
	if testing.Short() {
		t.Skip("builds binaries")
	}
	worker := filepath.Join(t.TempDir(), "worker")
	wd, _ := os.Getwd()
	t.Chdir(filepath.Join(wd, "..", "..", "internal", "workflowgen", "testdata"))
	if code, err := run([]string{"build", "-o", worker, "./worker"}); code != 0 || err != nil {
		t.Fatalf("build = %d, %v", code, err)
	}
	output, err := exec.Command(worker).Output()
	if err != nil || strings.Count(string(output), "\n") != 7 {
		t.Fatalf("worker registers:\n%s %v", output, err)
	}
	if code, _ := run([]string{"build", "-overlay=x.json", "./worker"}); code != 2 {
		t.Fatalf("build with -overlay = %d, want 2", code)
	}
}
