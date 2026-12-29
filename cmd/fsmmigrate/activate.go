package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// activation is what the one write that lets workers start rests on: the two reports, and what the operator says.
// It judges the reports again, by what is in them and not by the word at the top.
type activation struct {
	*bucketWriter
	verified *verifyReport
	approved *probeReport

	// tool is the commit this binary was built from, and acknowledged how many excluded versions the operator accepts.
	tool         string
	acknowledged int
	development  bool
}

// probeSchema is the storageprobe report this reads.
const probeSchema = "fsm.storageprobe.report/v1"

// probeApproves is the result of a report that approves a bucket for storage format 2.
const probeApproves = "APPROVED: storage format 2"

// probeReport is what activation asks of a storageprobe report. The rest of it is the operator's to keep.
type probeReport struct {
	Schema          string   `json:"schema"`
	Result          string   `json:"result"`
	ApprovesFormat2 bool     `json:"approves_format_2"`
	Refusals        []string `json:"refusals"`
	Run             struct {
		Started   time.Time `json:"started"`
		Finished  time.Time `json:"finished"`
		KeyPrefix string    `json:"key_prefix"`
	} `json:"run"`
	Sides []struct {
		Bucket    string `json:"bucket"`
		KeyPrefix string `json:"key_prefix"`
	} `json:"sides"`
}

func readReport(path string, into any) error {
	body, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, into); err != nil {
		return fmt.Errorf("report %s: %w", path, err)
	}
	return nil
}

// checkVerified refuses a verification that is not a whole pass, of this store, by this very tool.
func (a *activation) checkVerified() error {
	r := a.verified
	switch {
	case r.Schema != verifySchema:
		return fmt.Errorf("it is of schema %q, not %s", r.Schema, verifySchema)
	case r.Result != resultVerified || r.Error != "" || len(r.Findings) != 0:
		return fmt.Errorf("it says %s, with %d findings", r.Result, len(r.Findings))
	case r.Bucket != a.name || r.Prefix != a.prefix:
		return fmt.Errorf("it is of %s/%s", r.Bucket, r.Prefix)
	case r.Tool != a.tool:
		return fmt.Errorf("it is by the tool of commit %s, and this is %s", r.Tool, a.tool)
	case strings.Contains(a.tool, " ") || a.tool == unknownCommit:
		if !a.development {
			return fmt.Errorf("the tool is not a build of one clean commit: %s", a.tool)
		}
	}
	excluded := 0
	for _, c := range allChecks {
		i := slices.IndexFunc(r.Checks, func(got checkResult) bool { return got.Check == c })
		if i < 0 || r.Checks[i].Owed != r.Checks[i].Examined {
			return fmt.Errorf("it did not finish the check that %s", c)
		}
		if c == checkExcluded {
			excluded = r.Checks[i].Examined
		}
	}
	if r.Excluded != excluded || excluded != a.acknowledged {
		return fmt.Errorf("%d versions are excluded, whose runs may have been: -excluded %d says that you accept that", excluded, excluded)
	}
	return nil
}

// checkApproved refuses an approval that is not storageprobe's of this bucket and prefix for format 2, given
// after the source was inventoried and before the verification: what is verified has to be out of the old keys' reach.
func (a *activation) checkApproved() error {
	r := a.approved
	taken, takenErr := time.Parse(time.RFC3339, a.verified.SourceTaken)
	verifying, startedErr := time.Parse(time.RFC3339, a.verified.Started)
	switch {
	case takenErr != nil || startedErr != nil:
		return fmt.Errorf("the verification does not say when it was: %w", errors.Join(takenErr, startedErr))
	case r.Schema != probeSchema:
		return fmt.Errorf("it is of schema %q, not %s", r.Schema, probeSchema)
	case !r.ApprovesFormat2 || r.Result != probeApproves || len(r.Refusals) != 0:
		return fmt.Errorf("it does not approve storage format 2: %s, with %d refusals", r.Result, len(r.Refusals))
	case strings.TrimSuffix(r.Run.KeyPrefix, "/")+"/" != a.prefix:
		return fmt.Errorf("it is of prefix %s", r.Run.KeyPrefix)
	case len(r.Sides) != 2:
		return fmt.Errorf("it is of %d sides, not two", len(r.Sides))
	case !r.Run.Started.After(taken):
		return fmt.Errorf("it was made at %s, before the source was inventoried at %s", r.Run.Started, taken)
	case r.Run.Finished.IsZero() || r.Run.Finished.After(verifying):
		return fmt.Errorf("it was finished at %s, after the verification began at %s: verify again", r.Run.Finished, verifying)
	}
	for _, side := range r.Sides {
		if side.Bucket != a.name {
			return fmt.Errorf("it is of bucket %s", side.Bucket)
		}
	}
	return nil
}

// run activates the store, or finds that it is active by this migration.
func (a *activation) run(ctx context.Context) error {
	if err := a.checkVerified(); err != nil {
		return fmt.Errorf("the verification: %w", err)
	}
	migration, err := canonicalVersion(a.verified.Migration)
	if err != nil {
		return fmt.Errorf("the verification's migration: %w", err)
	}
	if err := a.checkApproved(); err != nil {
		return fmt.Errorf("the approval: %w", err)
	}

	body, etag, err := a.fetch(ctx, formatKey)
	if errors.Is(err, errGone) {
		return errors.New("the store has no format record")
	}
	if err != nil {
		return err
	}
	var record fsmv1.StorageFormat
	if err := decodeFormat2(body, &record); err != nil {
		return fmt.Errorf("the format record: %w", err)
	}
	switch {
	case record.GetGeneration() != targetGeneration || record.GetMigration() != migration.String():
		return fmt.Errorf("the store is on storage generation %d, by migration %q", record.GetGeneration(), record.GetMigration())
	case record.GetState() == fsmv1.StorageFormat_STATE_ACTIVE:
		return nil // an activation before this one, whose answer may have been lost
	case record.GetState() != fsmv1.StorageFormat_STATE_MIGRATING:
		return fmt.Errorf("the store is in state %s", record.GetState())
	}

	objects, err := a.objects(ctx)
	if err != nil {
		return err
	}
	if listingDigest(objects) != a.verified.Listing {
		return errors.New("the store is not what was verified: something has written to it since")
	}
	record.State = fsmv1.StorageFormat_STATE_ACTIVE
	active, err := marshal(&record)
	if err != nil {
		return err
	}
	return a.replace(ctx, formatKey, active, etag)
}

// listingDigest is of every key of a store, with its size and ETag.
func listingDigest(objects []object) string {
	var b strings.Builder
	for _, o := range objects {
		fmt.Fprintf(&b, "%q %d %q\n", o.Key, o.Size, o.ETag)
	}
	return digestOf([]byte(b.String()))
}
