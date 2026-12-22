//go:build race

package localworld

// raceEnabled reports whether the race detector is on, which slows the
// tests that fill a limit by many times.
const raceEnabled = true
