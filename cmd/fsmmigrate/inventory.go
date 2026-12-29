package main

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	format1v1 "github.com/ampbase-io/fsm/gen/fsm/format1/v1"

	"google.golang.org/protobuf/proto"
)

const inventorySchema = "fsmmigrate/inventory/1"

// inventory is what the source held before it was converted, written with none of the conversion's code: what
// verification holds the result to. On disk it is a header, a line for each key in order, and a line that
// says the file is whole and as it was written.
type inventory struct {
	header inventoryHeader
	lines  []inventoryLine

	// digest is of all that was read, by which a report says which inventory it went by.
	digest string
}

type inventoryHeader struct {
	Schema    string `json:"schema"`
	Migration string `json:"migration"`
	Tool      string `json:"tool"`
	Bucket    string `json:"bucket"`
	Prefix    string `json:"prefix"`
	Taken     string `json:"taken"`
}

type inventoryLine struct {
	object
	Kind kind `json:"kind"`

	// Run is on the line of a manifest, and of the history of a run with none.
	Run *inventoryRun `json:"run,omitempty"`

	// Holder is the run a lock names, and Capacity a roster's.
	Holder   string `json:"holder,omitempty"`
	Capacity int32  `json:"capacity,omitempty"`
}

// inventoryRun is what verification needs of a run to say what the conversion owes it.
type inventoryRun struct {
	Version   string `json:"version"`
	Class     class  `json:"class"`
	Type      string `json:"type"`
	ID        string `json:"id"`
	Action    string `json:"action"`
	Parent    string `json:"parent,omitempty"`
	Queue     string `json:"queue,omitempty"`
	Exclusive bool   `json:"exclusive,omitempty"`

	// Of a manifest only. LeaseEpoch is the fencing token. Kept is a digest of every field a conversion has to
	// leave as it is. FinalState and Response, a digest, are what it has to have: a finished run's are those of the
	// event that ended it.
	LeaseEpoch  int64  `json:"lease_epoch,omitempty"`
	CompletedAt int64  `json:"completed_at,omitempty"`
	Kept        string `json:"kept,omitempty"`
	FinalState  string `json:"final_state,omitempty"`
	Response    string `json:"response,omitempty"`
}

type inventoryEnd struct {
	Keys   int    `json:"keys"`
	SHA256 string `json:"sha256"` // of every byte before this line
}

func (s *source) inventory(b *bucketReader, migration string) *inventory {
	inv := &inventory{header: inventoryHeader{
		Schema: inventorySchema, Migration: migration, Tool: toolCommit(),
		Bucket: b.name, Prefix: b.prefix, Taken: s.now.UTC().Format(time.RFC3339),
	}}
	for _, o := range s.objects {
		p := s.parsed[o.Key]
		line := inventoryLine{object: o, Kind: p.kind, Capacity: s.capacities[o.Key]}
		if holder, ok := s.locks[o.Key]; ok {
			line.Holder = holder.String()
		}
		if r, ok := s.runs[p.version]; ok && (p.kind == kindManifest || p.kind == kindHistory && r.class == classArchived) {
			line.Run = r.inventoried()
		}
		inv.lines = append(inv.lines, line)
	}
	return inv
}

func (r runRecord) inventoried() *inventoryRun {
	return &inventoryRun{
		Version: r.version, Class: r.class, Type: r.Type, ID: r.ID, Action: r.Action,
		Parent: r.parent, Queue: r.queue, Exclusive: r.exclusive,
		LeaseEpoch: r.leaseEpoch, CompletedAt: r.completedAt, Kept: r.kept, FinalState: r.finalState, Response: r.response,
	}
}

// keptOf is a digest of what of a manifest a conversion has to leave as it is. The response is told apart.
func keptOf(m *format1v1.RunManifest) string {
	kept := proto.Clone(m).(*format1v1.RunManifest)
	kept.OwnerNode, kept.LeaseExpiry, kept.LeaseEpoch, kept.CompletedAt, kept.LatestResponse = "", 0, 0, 0, nil
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(kept)
	if err != nil {
		return "does not encode: " + err.Error()
	}
	return digestOf(body)
}

// digestOf tells no bytes, which are a response, from none, which is empty.
func digestOf(b []byte) string {
	if b == nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (i *inventory) write(w io.Writer) error {
	var (
		buffered = bufio.NewWriter(w)
		sum      = sha256.New()
		enc      = json.NewEncoder(io.MultiWriter(buffered, sum))
	)
	if err := enc.Encode(i.header); err != nil {
		return err
	}
	for _, line := range i.lines {
		if err := enc.Encode(line); err != nil {
			return err
		}
	}
	end := inventoryEnd{Keys: len(i.lines), SHA256: hex.EncodeToString(sum.Sum(nil))}
	return errors.Join(json.NewEncoder(buffered).Encode(end), buffered.Flush())
}

// readInventory reads an inventory whole and as it was written, or not at all: what one cut short leaves out
// would not be missed.
func readInventory(path string) (*inventory, error) {
	file, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	i, err := parseInventory(file)
	if err != nil {
		return nil, fmt.Errorf("inventory %s: %w", path, err)
	}
	return i, nil
}

func parseInventory(file []byte) (*inventory, error) {
	last := bytes.LastIndexByte(bytes.TrimSuffix(file, []byte("\n")), '\n') + 1
	lines := file[:last]
	var end inventoryEnd
	if err := decodeStrictly(file[last:], &end); err != nil {
		return nil, fmt.Errorf("it has no end: %w", err)
	}
	if end.SHA256 != digestOf(lines) {
		return nil, errors.New("it is not as it was written")
	}

	i := &inventory{digest: digestOf(file)}
	for line := range bytes.Lines(lines) {
		if i.header.Schema == "" {
			if err := decodeStrictly(line, &i.header); err != nil || i.header.Schema != inventorySchema {
				return nil, fmt.Errorf("its header is not one of %s: %w", inventorySchema, err)
			}
			continue
		}
		var l inventoryLine
		if err := decodeStrictly(line, &l); err != nil {
			return nil, err
		}
		if n := len(i.lines); l.Key == "" || n > 0 && l.Key <= i.lines[n-1].Key {
			return nil, fmt.Errorf("key %q is out of order", l.Key)
		}
		i.lines = append(i.lines, l)
	}
	if i.header.Schema == "" || end.Keys != len(i.lines) {
		return nil, fmt.Errorf("it has %d keys and counts %d", len(i.lines), end.Keys)
	}
	return i, nil
}

func decodeStrictly(line []byte, into any) error {
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	return dec.Decode(into)
}

// compare reports every key that is not as the inventory has it. The bucket may be another: a copy.
func (s *source) compare(b *bucketReader, held *inventory) {
	if held.header.Prefix != s.prefix {
		s.found(notInventoried, "", "the inventory is of prefix %s", held.header.Prefix)
	}
	now, then := s.inventory(b, "").lines, held.lines
	for len(now) > 0 || len(then) > 0 {
		order := -1 // an empty list's first key comes last
		switch {
		case len(now) == 0:
			order = 1
		case len(then) > 0:
			order = cmp.Compare(now[0].Key, then[0].Key)
		}
		switch {
		case order < 0:
			s.found(notInventoried, now[0].Key, "the inventory does not have it")
			now = now[1:]
		case order > 0:
			s.found(notInventoried, then[0].Key, "it is gone")
			then = then[1:]
		default:
			if !now[0].same(then[0]) {
				s.found(notInventoried, now[0].Key, "it is not what the inventory has")
			}
			now, then = now[1:], then[1:]
		}
	}
}

func (l inventoryLine) same(other inventoryLine) bool {
	a, b := l, other
	if (a.Run == nil) != (b.Run == nil) || a.Run != nil && *a.Run != *b.Run {
		return false
	}
	a.Run, b.Run = nil, nil
	return a == b
}
