package runner

import "github.com/marcioapm/lux/internal/gitws"

// This package's tests use bare repositories on disk, and git
// http-backend on loopback, as remotes.
func init() { gitws.AllowLocalRemotesInTests() }
