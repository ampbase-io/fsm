package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"time"

	format1v1 "github.com/ampbase-io/fsm/gen/fsm/format1/v1"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// Verification works out from the source inventory every key a converted store has to hold, and what has to be
// under it. The store is right if it holds those keys and no other, each as owed. It shares the record types
// and the reader with the conversion and nothing else: what the two repeat, they repeat on purpose.

// check is one thing that is verified, by the keys it is of.
type check string

const (
	checkFormat     check = "the format record is this migration's, and not active"
	checkFinished   check = "a finished run's manifest is unowned and as it was, with its FINISH's end"
	checkUnfinished check = "an unfinished run's manifest is unowned and as it was"
	checkArchived   check = "an archived run's compact record says what its history does"
	checkExcluded   check = "a START that left no run has its version excluded"
	checkEntry      check = "a run that is over has its resource entry"
	checkCompletion check = "a child that is over has its completion entry"
	checkMarker     check = "a finished run has the due marker it names"
	checkLock       check = "an unfinished run holds its lock"
	checkLink       check = "an unfinished child has its link"
	checkRoster     check = "a roster keeps its capacity and admits nobody"
	checkCopy       check = "a history record is under its UTC date"
	checkUnchanged  check = "nothing else has changed"
)

// allChecks is every check there is. A report without one of them is not a pass.
var allChecks = []check{checkFormat, checkFinished, checkUnfinished, checkArchived, checkExcluded, checkEntry, checkCompletion,
	checkMarker, checkLock, checkLink, checkRoster, checkCopy, checkUnchanged}

// owed is what has to be under one key.
type owed struct {
	check check

	// listed is asked of what the listing says, and body, if set, of the object itself.
	listed func(object) error
	body   func(context.Context, []byte) error
}

type verification struct {
	*bucketReader
	inventory *inventory
	migration ulid.ULID

	owes    map[string]owed
	listing string // a digest
}

// verifyReport is the record of a verification, passed or not.
type verifyReport struct {
	Schema    string `json:"schema"`
	Result    string `json:"result"`
	Error     string `json:"error,omitempty"`
	Tool      string `json:"tool"`
	Bucket    string `json:"bucket"`
	Prefix    string `json:"prefix"`
	Migration string `json:"migration"`
	Inventory string `json:"inventory_sha256"`

	// SourceTaken is when the inventory was, which is before anything was converted.
	SourceTaken string `json:"source_taken"`

	Started  string `json:"started"`
	Finished string `json:"finished"`

	// Excluded is how many versions the migration knows too little of, for an operator to acknowledge.
	Excluded int `json:"excluded"`

	// Listing is a digest of the store as it was listed, which has to be the same when it is activated.
	Listing string `json:"listing_sha256"`

	Checks   []checkResult `json:"checks"`
	Findings []finding     `json:"findings"`
}

type checkResult struct {
	Check    check `json:"check"`
	Owed     int   `json:"owed"`
	Examined int   `json:"examined"`
}

const (
	verifySchema   = "fsmmigrate/verify/1"
	resultVerified = "VERIFIED"
)

// What verification finds.
const (
	missingKey problem = "missing"
	surplusKey problem = "surplus"
	notAsOwed  problem = "not_as_owed"
)

func verify(ctx context.Context, b *bucketReader, inv *inventory) *verifyReport {
	started := time.Now()
	r := &verifyReport{
		Schema: verifySchema, Result: resultIncomplete, Tool: toolCommit(), Bucket: b.name, Prefix: b.prefix,
		Migration: inv.header.Migration, Inventory: inv.digest, SourceTaken: inv.header.Taken, Started: started.UTC().Format(time.RFC3339),
	}
	v := &verification{bucketReader: b, inventory: inv}
	examined, owes, findings, err := v.run(ctx)
	r.Finished = time.Now().UTC().Format(time.RFC3339)
	if err != nil {
		r.Error = err.Error()
		return r
	}

	counts := map[check]*checkResult{}
	for _, o := range owes {
		if counts[o.check] == nil {
			counts[o.check] = &checkResult{Check: o.check}
		}
		counts[o.check].Owed++
	}
	for _, c := range examined {
		counts[c].Examined++
	}
	whole := true
	for _, c := range allChecks {
		result := checkResult{Check: c}
		if counts[c] != nil {
			result = *counts[c]
			delete(counts, c)
		}
		whole = whole && result.Owed == result.Examined
		r.Checks = append(r.Checks, result)
		if c == checkExcluded {
			r.Excluded = result.Owed
		}
	}
	r.Findings, r.Listing = findings, v.listing
	r.Result = resultRefused
	if whole && len(counts) == 0 && len(findings) == 0 {
		r.Result = resultVerified
	}
	return r
}

// run returns the check of every key that was examined, whatever was found, and what was owed.
func (v *verification) run(ctx context.Context) (examined []check, owes map[string]owed, findings []finding, err error) {
	if v.inventory.header.Bucket != v.name || v.inventory.header.Prefix != v.prefix {
		return nil, nil, nil, fmt.Errorf("the inventory is of %s/%s", v.inventory.header.Bucket, v.inventory.header.Prefix)
	}
	if v.migration, err = canonicalVersion(v.inventory.header.Migration); err != nil {
		return nil, nil, nil, fmt.Errorf("the inventory's migration: %w", err)
	}
	if err := v.workOut(); err != nil {
		return nil, nil, nil, err
	}
	objects, err := v.objects(ctx)
	if err != nil {
		return nil, nil, nil, err
	}

	listed := map[string]bool{}
	for _, o := range objects {
		listed[o.Key] = true
	}
	for key, o := range v.owes {
		if !listed[key] {
			findings = append(findings, finding{Problem: missingKey, Key: key, Detail: string(o.check)})
		}
	}

	type outcome struct {
		check check
		found *finding
	}
	outcomes := make([]outcome, len(objects))
	indexes := make([]int, len(objects))
	for i := range indexes {
		indexes[i] = i
	}
	if err := each(ctx, indexes, func(ctx context.Context, i int) error {
		object := objects[i]
		owed, ok := v.owes[object.Key]
		if !ok {
			outcomes[i].found = &finding{Problem: surplusKey, Key: object.Key, Detail: "nothing in the source asks for it"}
			return nil
		}
		wrong := owed.listed(object)
		if wrong == nil && owed.body != nil {
			body, err := v.get(ctx, object.Key)
			if err != nil {
				return err
			}
			wrong = owed.body(ctx, body)
		}
		if failed, ok := errors.AsType[*unread](wrong); ok {
			return failed.err
		}
		outcomes[i].check = owed.check
		if wrong != nil {
			outcomes[i].found = &finding{Problem: notAsOwed, Key: object.Key, Detail: fmt.Sprintf("%s: %v", owed.check, wrong)}
		}
		return nil
	}); err != nil {
		return nil, nil, nil, err
	}
	// What was read is the store only if it stood still. A write after this one is what revoked keys are for.
	again, err := v.objects(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	if !slices.Equal(objects, again) {
		return nil, nil, nil, errors.New("the store changed while it was read")
	}

	v.listing = listingDigest(objects)

	for _, o := range outcomes {
		if o.check != "" {
			examined = append(examined, o.check)
		}
		if o.found != nil {
			findings = append(findings, *o.found)
		}
	}
	slices.SortFunc(findings, func(a, b finding) int { return strings.Compare(a.Key, b.Key) })
	return examined, v.owes, findings, nil
}

// unread is a read a check needed that storage failed, which says nothing of the store.
type unread struct{ err error }

func (u *unread) Error() string { return u.err.Error() }

func (v *verification) owe(key string, o owed) error {
	if other, twice := v.owes[key]; twice {
		return fmt.Errorf("%s is owed twice: %s, and %s", key, other.check, o.check)
	}
	if o.listed == nil {
		o.listed = func(object) error { return nil }
	}
	v.owes[key] = o
	return nil
}

// workOut goes over the inventory and says what is owed under which key.
func (v *verification) workOut() error {
	v.owes = map[string]owed{}
	steps := []error{v.owe("format", owed{check: checkFormat, body: v.isMigrating})}

	known, named := map[string]inventoryRun{}, map[string]bool{}
	histories := map[ulid.ULID][]string{}
	for _, line := range v.inventory.lines {
		p, err := parseKey(line.Key)
		if err != nil || p.kind != line.Kind {
			return fmt.Errorf("the inventory has key %s of kind %s: %w", line.Key, line.Kind, err)
		}
		if line.Run != nil {
			// An archived run may have a history under each of two dates, and is owed once.
			switch other, twice := known[line.Run.Version]; {
			case !twice:
				known[line.Run.Version] = *line.Run
				steps = append(steps, v.oweRun(line))
			case other != *line.Run:
				return fmt.Errorf("the inventory has two accounts of run %s", line.Run.Version)
			}
		}
		switch line.Kind {
		case kindManifest, kindHistory:
			if line.Kind == kindHistory {
				histories[p.version] = append(histories[p.version], line.Key)
				steps = append(steps, v.oweSame(line))
			} else if line.Run == nil {
				return fmt.Errorf("the inventory says nothing of the run of %s", line.Key)
			}
		case kindRoster:
			steps = append(steps, v.oweRoster(line))
		case kindLock:
			if line.Holder == "" {
				return fmt.Errorf("the inventory does not say who holds %s", line.Key)
			}
			named[line.Holder] = true
		case kindEvent:
			named[p.version.String()] = true
			steps = append(steps, v.oweSame(line))
		case kindLink:
			named[p.version.String()] = true
		case kindIndex, kindCancel, kindSignal:
			steps = append(steps, v.oweSame(line))
		default:
			return fmt.Errorf("the inventory has %s, of kind %s", line.Key, line.Kind)
		}
	}
	for version := range named {
		if _, ok := known[version]; !ok {
			steps = append(steps, v.owe("runs/"+version, owed{check: checkExcluded, body: func(_ context.Context, body []byte) error { return v.isExclusion(version, body) }}))
		}
	}
	for version, keys := range histories {
		if _, ok := known[version.String()]; !ok {
			return fmt.Errorf("the inventory says nothing of the run of %s", keys[0])
		}
		utc := "history/" + historyDates(version)[0] + "/" + version.String()
		if slices.Contains(keys, utc) {
			continue
		}
		steps = append(steps, v.owe(utc, owed{check: checkCopy, body: func(ctx context.Context, body []byte) error {
			original, err := v.get(ctx, keys[0])
			switch {
			case errors.Is(err, errGone):
				return errors.New("the original is gone")
			case err != nil:
				return &unread{err}
			case !bytes.Equal(original, body):
				return fmt.Errorf("it is not what %s is", keys[0])
			}
			return nil
		}}))
	}
	return errors.Join(steps...)
}

func (v *verification) oweSame(line inventoryLine) error {
	return v.owe(line.Key, owed{check: checkUnchanged, listed: func(now object) error {
		if now != line.object {
			return fmt.Errorf("it had %d bytes and ETag %s, and has %d and %s", line.Size, line.ETag, now.Size, now.ETag)
		}
		return nil
	}})
}

func isEmpty(o object) error {
	if o.Size != 0 {
		return fmt.Errorf("it holds %d bytes", o.Size)
	}
	return nil
}

// oweRun is what is owed for one run: its record, and what leads to it.
func (v *verification) oweRun(line inventoryLine) error {
	run := *line.Run
	version, err := canonicalVersion(run.Version)
	if err != nil {
		return fmt.Errorf("the inventory's run of %s: %w", line.Key, err)
	}
	record := "runs/" + run.Version
	if run.Class == classUnfinished {
		steps := []error{
			v.owe(record, owed{check: checkUnfinished, body: func(_ context.Context, body []byte) error { return v.isManifest(run, 0, body) }}),
			v.owe(run.lockKey(), owed{check: checkLock, body: func(_ context.Context, body []byte) error { return isLockOf(run, body) }}),
		}
		if run.Parent != "" {
			steps = append(steps, v.owe("children/"+run.Parent+"/"+run.Version, owed{check: checkLink, body: func(_ context.Context, body []byte) error {
				if string(body) != run.Version {
					return fmt.Errorf("it holds %q", body)
				}
				return nil
			}}))
		}
		return errors.Join(steps...)
	}

	inverted := version
	for i, b := range inverted {
		inverted[i] = 0xff - b
	}
	entry := strings.Join([]string{"runs-by-resource", url.PathEscape(run.Type), url.PathEscape(run.ID), inverted.String(), url.PathEscape(run.Action)}, "/")
	steps := []error{v.owe(entry, owed{check: checkEntry, listed: isEmpty})}
	if run.Parent != "" {
		steps = append(steps, v.owe("runs-by-parent/"+run.Parent+"/"+run.Version, owed{check: checkCompletion, listed: isEmpty}))
	}
	switch run.Class {
	case classFinished:
		stamp := run.CompletedAt
		if stamp == 0 {
			stamp = int64(v.migration.Time() / 1000)
		}
		steps = append(steps,
			v.owe(fmt.Sprintf("archive-due/%010d/%s", stamp, run.Version), owed{check: checkMarker, listed: isEmpty}),
			v.owe(record, owed{check: checkFinished, body: func(_ context.Context, body []byte) error { return v.isManifest(run, stamp, body) }}))
	case classArchived:
		steps = append(steps, v.owe(record, owed{check: checkArchived, body: func(ctx context.Context, body []byte) error { return v.isCompact(ctx, line.Key, body) }}))
	default:
		return fmt.Errorf("the inventory's run %s is %q", run.Version, run.Class)
	}
	return errors.Join(steps...)
}

func (r inventoryRun) lockKey() string {
	return runRecord{version: r.Version, resource: resource{r.Type, r.ID, r.Action}, queue: r.Queue, exclusive: r.Exclusive}.lockKey()
}

func (v *verification) isMigrating(_ context.Context, body []byte) error {
	want := &fsmv1.StorageFormat{Generation: targetGeneration, State: fsmv1.StorageFormat_STATE_MIGRATING, Migration: v.inventory.header.Migration}
	return is(body, &fsmv1.StorageFormat{}, want)
}

// is holds a record to be exactly the one owed, a field neither side knows included.
func is(body []byte, into, want proto.Message) error {
	if err := decodeFormat2(body, into); err != nil {
		return err
	}
	if !proto.Equal(into, want) {
		return fmt.Errorf("it is {%v}, want {%v}", into, want)
	}
	return nil
}

func decodeFormat2(body []byte, into proto.Message) error {
	if len(body) == 0 {
		return errors.New("the object is empty")
	}
	if err := proto.Unmarshal(body, into); err != nil {
		return err
	}
	// Asked before anything is read back as format 1's: there a field that format left behind is a known one.
	if hasUnknown(into.ProtoReflect()) {
		return errors.New("it has a field format 2 does not define")
	}
	return nil
}

// isManifest holds a converted manifest to the source's. What is not named here is under the digest.
func (v *verification) isManifest(run inventoryRun, stamp int64, body []byte) error {
	var m fsmv1.RunManifest
	if err := decodeFormat2(body, &m); err != nil {
		return err
	}
	switch {
	case m.GetGeneration() != targetGeneration:
		return fmt.Errorf("it is of storage generation %d", m.GetGeneration())
	case m.GetOwnerNode() != "" || m.GetOwnerEpoch() != 0:
		return fmt.Errorf("it is owned by %q at epoch %d", m.GetOwnerNode(), m.GetOwnerEpoch())
	case m.GetLeaseEpoch() != run.LeaseEpoch:
		return fmt.Errorf("its fencing token is %d and was %d", m.GetLeaseEpoch(), run.LeaseEpoch)
	case m.GetCompletionStamp() != stamp:
		return fmt.Errorf("its completion stamp is %d, want %d", m.GetCompletionStamp(), stamp)
	case m.GetFinalState() != run.FinalState:
		return fmt.Errorf("its final state is %q, want %q", m.GetFinalState(), run.FinalState)
	case m.GetAbortCause() != fsmv1.StartAbortCause_START_ABORT_CAUSE_UNSPECIFIED:
		return fmt.Errorf("it has the abort cause %s", m.GetAbortCause())
	case digestOf(m.LatestResponse) != run.Response:
		return errors.New("its response is not the one owed")
	}

	// The rest is as format 1 had it, in fields both number alike.
	m.Generation, m.CompletionStamp, m.FinalState = 0, 0, ""
	rest, err := proto.Marshal(&m)
	if err != nil {
		return err
	}
	var old format1v1.RunManifest
	if err := proto.Unmarshal(rest, &old); err != nil {
		return err
	}
	if hasUnknown(old.ProtoReflect()) || keptOf(&old) != run.Kept {
		return errors.New("a field the migration leaves alone has changed")
	}
	return nil
}

// isCompact holds an archived run's record to the history it was made from.
func (v *verification) isCompact(ctx context.Context, historyKey string, body []byte) error {
	history, err := v.get(ctx, historyKey)
	switch {
	case errors.Is(err, errGone):
		return fmt.Errorf("%s is gone", historyKey)
	case err != nil:
		return &unread{err}
	}
	var h format1v1.HistoryEvent
	if err := decode(history, &h); err != nil {
		return fmt.Errorf("%s: %w", historyKey, err)
	}
	active, last := h.GetActiveEvent(), h.GetLastEvent()
	_, event, _ := strings.Cut(string(active.GetEndEvent()), "/"+string(active.GetStartVersion())+"/")
	ended, err := canonicalVersion(event)
	if err != nil {
		return fmt.Errorf("%s ends with %q: %w", historyKey, active.GetEndEvent(), err)
	}
	return is(body, &fsmv1.RunManifest{}, &fsmv1.RunManifest{
		Status: fsmv1.RunState_RUN_STATE_ARCHIVED, Generation: targetGeneration, CompletionStamp: int64(ended.Time() / 1000),
		RunVersion: active.GetStartVersion(), EndEventKey: active.GetEndEvent(),
		ResourceType: last.GetResourceType(), ResourceId: last.GetId(), Action: last.GetAction(),
		Parent: active.GetOptions().GetParent(), Queue: active.GetOptions().GetQueue(), Exclusive: active.GetOptions().GetExclusive(),
		Error: last.GetError(), ErrorState: last.GetErrorState(), HaltKind: fsmv1.HaltKind(last.GetHaltKind()),
	})
}

// isExclusion holds an excluded version's record to say no more than that. Who it was is not verified, and
// nothing goes by it.
func (v *verification) isExclusion(version string, body []byte) error {
	var m fsmv1.RunManifest
	if err := decodeFormat2(body, &m); err != nil {
		return err
	}
	return is(body, &fsmv1.RunManifest{}, &fsmv1.RunManifest{
		Status: fsmv1.RunState_RUN_STATE_ABORTED, AbortCause: fsmv1.StartAbortCause_START_ABORT_CAUSE_EXCLUDED,
		Generation: targetGeneration, RunVersion: []byte(version),
		ResourceType: m.GetResourceType(), ResourceId: m.GetResourceId(), Action: m.GetAction(), Parent: m.GetParent(), Error: m.GetError(),
	})
}

func isLockOf(run inventoryRun, body []byte) error {
	want := &fsmv1.ResourceLock{RunVersion: []byte(run.Version)}
	if run.Parent != "" {
		want.Parent = []byte(run.Parent)
	}
	return is(body, &fsmv1.ResourceLock{}, want)
}

func (v *verification) oweRoster(line inventoryLine) error {
	return v.owe(line.Key, owed{check: checkRoster, body: func(_ context.Context, body []byte) error {
		return is(body, &fsmv1.QueueFile{}, &fsmv1.QueueFile{Capacity: line.Capacity, Revision: 1})
	}})
}

func (r *verifyReport) write(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

func (r *verifyReport) summarize(w io.Writer) {
	fmt.Fprintf(w, "%s: %s/%s, migration %s\n", r.Result, r.Bucket, r.Prefix, r.Migration)
	for _, c := range r.Checks {
		fmt.Fprintf(w, "  %6d of %d: %s\n", c.Examined, c.Owed, c.Check)
	}
	for i, f := range r.Findings {
		if i == 20 {
			fmt.Fprintf(w, "  and %d more\n", len(r.Findings)-i)
			break
		}
		fmt.Fprintf(w, "  %s %s: %s\n", f.Problem, f.Key, f.Detail)
	}
	if r.Excluded > 0 {
		fmt.Fprintf(w, "%d versions are excluded: whether they ran is not known\n", r.Excluded)
	}
}
