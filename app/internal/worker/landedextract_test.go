package worker

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// A directory the layer lists has its entry's time, in whole seconds; one
// it only implies has the time it was written, wherever the clocks are.
func TestImpliedInTellsListedFromImplied(t *testing.T) {
	root := t.TempDir()
	began := time.Now().Add(-time.Second)
	for _, d := range []string{"listed/implied/deep", "implied/listed", "ahead"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	old, ahead := time.Unix(1700000000, 0), time.Unix(time.Now().Unix()+30, 0)
	for d, at := range map[string]time.Time{"listed": old, "implied/listed": old, "ahead": ahead} {
		if err := os.Chtimes(filepath.Join(root, d), at, at); err != nil {
			t.Fatal(err)
		}
	}
	got, entry, err := impliedIn(root, began)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"implied", "listed/implied", "listed/implied/deep"}; !slices.Equal(got, want) || entry {
		t.Errorf("implied %v root entry %t, want %v and none", got, entry, want)
	}
	if err := os.Chtimes(root, old, old); err != nil {
		t.Fatal(err)
	}
	if _, entry, _ = impliedIn(root, began); !entry {
		t.Error("the root directory's entry wasn't seen")
	}
}
