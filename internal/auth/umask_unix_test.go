//go:build unix

package auth

import "syscall"

// Run this package's tests under umask 0002, the default on several Linux
// distributions, whatever the caller's umask is. t.TempDir() is then
// group-writable, which disables the disk cache, so a test that should have used
// usableCacheDir fails everywhere rather than only on those machines.
//
// The umask is process-wide, so it is set once, before any test runs.
func init() {
	syscall.Umask(0o002)
}
