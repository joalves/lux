package gitws

// This package's tests use bare repositories on disk as remotes.
func init() { AllowLocalRemotesInTests() }
