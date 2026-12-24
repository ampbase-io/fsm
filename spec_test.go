package fsm

import (
	"os"
	"regexp"
	"strconv"
	"testing"
)

// TestSpecIsOfThisGeneration holds the TLA+ model of the object backend to the storage generation it
// was last compared with. When this fails, read what the change means for docs/spec/fsm.tla, change the
// model if it does, run docs/spec/check.sh, and only then raise StorageGeneration there.
func TestSpecIsOfThisGeneration(t *testing.T) {
	spec, err := os.ReadFile("docs/spec/fsm.tla")
	if err != nil {
		t.Fatal(err)
	}
	stated := regexp.MustCompile(`(?m)^StorageGeneration == (\d+)$`).FindSubmatch(spec)
	if stated == nil {
		t.Fatal("docs/spec/fsm.tla states no StorageGeneration")
	}
	if want := strconv.Itoa(int(storageGeneration)); string(stated[1]) != want {
		t.Errorf("docs/spec/fsm.tla describes storage generation %s, and this is %s", stated[1], want)
	}
}
