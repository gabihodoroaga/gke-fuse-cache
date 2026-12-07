package version

import "testing"

func TestShortCommitAndString(t *testing.T) {
	origVer, origCommit := Version, Commit
	t.Cleanup(func() {
		Version = origVer
		Commit = origCommit
	})

	Version = "1.0.3"
	Commit = "81e69ca"
	if got := ShortCommit(); got != "81e69ca" {
		t.Fatalf("ShortCommit() = %q, want 81e69ca", got)
	}
	if got := String(); got != "1.0.3 (81e69ca)" {
		t.Fatalf("String() = %q, want 1.0.3 (81e69ca)", got)
	}

	Commit = "81e69ca1234567890abcdef1234567890abcdef1"
	if got := ShortCommit(); got != "81e69ca" {
		t.Fatalf("ShortCommit() full SHA = %q, want 81e69ca", got)
	}

	Commit = ""
	if got := ShortCommit(); got == "" {
		t.Fatal("ShortCommit() empty fallback should not return empty string")
	}
}
