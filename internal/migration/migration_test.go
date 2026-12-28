package migration

import (
	"slices"
	"strings"
	"testing"
	"testing/fstest"
)

func TestLoad(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		files []string
		want  []string
		err   string
	}{
		"in order":     {files: []string{"0002_add_locks.sql", "0001_initial.sql"}, want: []string{"0001_initial.sql", "0002_add_locks.sql"}},
		"gap":          {files: []string{"0001_initial.sql", "0003_add_locks.sql"}, err: "is numbered 3, want 2"},
		"duplicate":    {files: []string{"0001_initial.sql", "0002_a.sql", "0002_b.sql"}, err: "is numbered 2, want 3"},
		"from zero":    {files: []string{"0000_initial.sql"}, err: "is numbered 0, want 1"},
		"misnamed":     {files: []string{"1_initial.sql"}, err: "is not named like"},
		"no directory": {err: "read migrations"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			files := fstest.MapFS{}
			for _, file := range test.files {
				files["migrations/"+file] = &fstest.MapFile{Data: []byte(file)}
			}
			got, err := Load(files)
			if test.err != "" {
				if err == nil || !strings.Contains(err.Error(), test.err) {
					t.Fatalf("Load err = %v, want %q", err, test.err)
				}
				return
			}
			if err != nil || !slices.Equal(got, test.want) {
				t.Fatalf("Load = %q err=%v, want %q", got, err, test.want)
			}
		})
	}
}
