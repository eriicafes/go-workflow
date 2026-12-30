// Package migration reads the SQL migrations a World embeds.
package migration

import (
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"strconv"
)

// MustLoad is Load for files embedded in the program. It panics when they
// are misnumbered.
func MustLoad(files fs.FS) []string {
	migrations, err := Load(files)
	if err != nil {
		panic(err)
	}
	return migrations
}

// Load returns the SQL of the files in the migrations directory of files, in
// order. They are named by version and description, as 0001_initial.sql, and
// numbered from 1 without gaps, so a migration's version is its index plus
// one.
func Load(files fs.FS) ([]string, error) {
	const dir = "migrations"
	entries, err := fs.ReadDir(files, dir)
	if err != nil {
		return nil, fmt.Errorf("workflow: read migrations: %w", err)
	}
	var migrations []string
	for _, entry := range entries {
		match := fileName.FindStringSubmatch(entry.Name())
		if match == nil {
			return nil, fmt.Errorf("workflow: migration %s is not named like 0001_initial.sql", entry.Name())
		}
		if version, _ := strconv.Atoi(match[1]); version != len(migrations)+1 {
			return nil, fmt.Errorf("workflow: migration %s is numbered %d, want %d", entry.Name(), version, len(migrations)+1)
		}
		data, err := fs.ReadFile(files, path.Join(dir, entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("workflow: read migration %s: %w", entry.Name(), err)
		}
		migrations = append(migrations, string(data))
	}
	return migrations, nil
}

var fileName = regexp.MustCompile(`^(\d{4})_[a-z0-9_]+\.sql$`)
