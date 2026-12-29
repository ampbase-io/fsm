package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	format1v1 "github.com/ampbase-io/fsm/gen/fsm/format1/v1"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// command runs fsmmigrate on a store, and returns what it printed.
func command(t *testing.T, stored *fake.S3, name string, args ...string) (string, error) {
	t.Helper()
	var out strings.Builder
	args = append([]string{name, "-bucket", stored.Bucket()}, args...)
	err := run(t.Context(), args, &out, func(context.Context, string) (*s3.Client, error) { return stored.Client(), nil })
	return out.String(), err
}

// TestSourceInventory writes an inventory, holds the same store to it, and then the store with one thing
// changed: an object that is new, gone, or not what it was.
func TestSourceInventory(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		change func(*testing.T, *fixture)
		found  string
	}{
		"nothing":        {all(), ""},
		"an object more": {put("index/a/b/c/01E5VRJ4G000000000000000A1", ""), "the inventory does not have it"},
		"an object less": {remove("signals/", "signaled"), "it is gone"},
		"another capacity": {func(t *testing.T, f *fixture) {
			alter(t, f, "fsm/queues/line", &format1v1.QueueFile{}, func(q *format1v1.QueueFile) { q.Capacity = 9 })
		}, "not what the inventory has"},
		"another token":      {alterManifest("loop", func(m *format1v1.RunManifest) { m.LeaseEpoch++ }), "not what the inventory has"},
		"another transition": {alterManifest("loop", func(m *format1v1.RunManifest) { m.CompletedStates = nil }), "not what the inventory has"},
		"another reason":     {func(t *testing.T, f *fixture) { f.Objects[f.key(t, "cancel/", "canceled")] = []byte("x") }, "not what the inventory has"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			file := func(name string) string { return filepath.Join(dir, name) }
			f := load(t, "unfinished")
			// ETags are of the content here, as Tigris's are, so another copy of the store compares.
			source := f.store(t)
			source.ContentETags = true
			if out, err := command(t, source, "inventory", "-migration", testMigration, "-out", file("inventory"), "-report", file("r1")); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}

			tc.change(t, f)
			other := f.store(t)
			other.ContentETags = true
			out, err := command(t, other, "inventory", "-compare", file("inventory"), "-report", file("r2"))
			if (err == nil) != (tc.found == "") || !strings.Contains(out, tc.found) {
				t.Errorf("compared: %v\n%s", err, out)
			}
			// A conversion begins only from the source as it was inventoried.
			before := dump(t, other)
			_, err = command(t, other, "convert", "-migration", testMigration, "-development", "-apply", "-inventory", file("inventory"))
			if (err == nil) != (tc.found == "") {
				t.Errorf("converted: %v", err)
			}
			if after := dump(t, other); err != nil && (len(after) != len(before) || after["format"] != nil) {
				t.Error("the refused conversion wrote")
			}
		})
	}
}

// TestNoInventoryOfARefusedStore: there is none to convert from while anything is unresolved.
func TestNoInventoryOfARefusedStore(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "inventory")
	_, err := command(t, load(t, "conflict").store(t), "inventory", "-migration", testMigration, "-out", path, "-report", filepath.Join(dir, "r"))
	if !errors.Is(err, errRefused) {
		t.Errorf("got %v, want a refusal", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("an inventory was written: %v", err)
	}
}

// TestInventoryAsksFirst: what it could not write in the end is refused before the store is read.
func TestInventoryAsksFirst(t *testing.T) {
	t.Parallel()
	stored := load(t, "finished").store(t)
	there := inventoryOf(t, stored)
	reads := stored.ConsistentReads()
	for name, args := range map[string][]string{
		"an inventory that is there": {"-migration", testMigration, "-out", there},
		"a report that is there":     {"-report", there},
		"a migration to come":        {"-migration", "7ZZZZZZZZZ0000000000000000", "-out", there + "2"},
	} {
		if _, err := command(t, stored, "inventory", args...); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if stored.ConsistentReads() != reads {
		t.Error("the store was read")
	}
}

// TestConvertNeedsItsInventory: -apply begins with none but its own.
func TestConvertNeedsItsInventory(t *testing.T) {
	t.Parallel()
	stored := load(t, "finished").store(t)
	path := inventoryOf(t, stored)
	for name, args := range map[string][]string{
		"none":                {"-migration", testMigration},
		"another migration's": {"-migration", "01MB0000000000000000000001", "-inventory", path},
	} {
		if _, err := command(t, stored, "convert", append(args, "-development", "-apply")...); err == nil {
			t.Errorf("%s: the conversion began", name)
		}
	}
	if dump(t, stored)["format"] != nil {
		t.Error("the store was marked")
	}
}

// TestInventoryIsReadWhole: a file with anything missing, changed in order or added is none.
func TestInventoryIsReadWhole(t *testing.T) {
	t.Parallel()
	path := inventoryOf(t, load(t, "unfinished").store(t))
	whole, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readInventory(path); err != nil {
		t.Fatal(err)
	}
	lines := bytes.SplitAfter(whole, []byte("\n"))
	lines = lines[:len(lines)-1]
	join := func(parts ...[][]byte) []byte { return bytes.Join(slices.Concat(parts...), nil) }
	for name, body := range map[string][]byte{
		"empty":            nil,
		"no end":           join(lines[:len(lines)-1]),
		"cut in a line":    whole[:len(whole)/2],
		"a line less":      join(lines[:5], lines[6:]),
		"a line twice":     join(lines[:6], lines[5:]),
		"more after it":    join(lines, lines[1:2]),
		"no header":        join(lines[1:]),
		"another schema":   bytes.Replace(whole, []byte(inventorySchema), []byte("other/1"), 1),
		"a number changed": bytes.Replace(whole, []byte(`"lease_epoch":1`), []byte(`"lease_epoch":2`), 1),
		"a key on the end": bytes.Replace(whole, []byte(`{"keys":`), []byte(`{"key":"z","keys":`), 1),
		"an unknown word":  bytes.Replace(whole, []byte(`"kind"`), []byte(`"kinds"`), 1),
	} {
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := readInventory(path); err == nil {
			t.Errorf("%s: it was read", name)
		}
	}
}
