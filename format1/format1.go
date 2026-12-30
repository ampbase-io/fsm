// Package format1 answers one question about a store of storage format 1, which v0.1.x wrote: is anything left
// to run in it? It is for a service that moves from v0.1.x to v0.2.0 and wants to know, before it opens a new
// prefix, that the old one is drained. docs/notes/row-11-migration.md is the procedure, and the command
// `fsmmigrate inventory -drained` gives the same answer with a report.
//
// It only reads: it sends ListObjectsV2 and GetObject, and a key that may do no more is enough. It is of use for
// the move alone, and may be removed in a later release.
package format1

import (
	"context"
	"errors"
	"strings"

	"github.com/ampbase-io/fsm/internal/inventory"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Left returns what is left to run under the prefix of a v0.1.x store: each unfinished run, lock and queue entry,
// a line for each. The lines are for people, and their text may change. None, and a nil error, means that the
// store is drained.
//
// A record or key that cannot be read or is not known counts as left, since it may be a run. So a prefix that
// holds a format 2 store is never drained, and neither is one that has the new store's prefix under it.
//
// An error means that the store was not read whole, and says nothing of what is left. Try again.
//
// A prefix with nothing under it is drained. Left cannot tell a store that never was from a prefix mistyped, so
// it is for the caller to give the one the v0.1.x fleet had: "fsm/" if its ObjectStorageConfig.Prefix was not
// set. Left does not take an empty string for that, and returns an error.
//
// It reads every manifest, history record, lock and roster under the prefix with the client given, which must
// address the bucket path-style, as ObjectStorageConfig.Client does. The answer is of the moment it was read: a
// v0.1.x process that can still write to the prefix can start another run after it.
func Left(ctx context.Context, client *s3.Client, bucket, prefix string) ([]string, error) {
	switch {
	case client == nil:
		return nil, errors.New("format1: no S3 client")
	case bucket == "":
		return nil, errors.New("format1: no bucket")
	case strings.Trim(prefix, "/") == "":
		return nil, errors.New(`format1: no prefix: a v0.1.x store that was given none is under "fsm/"`)
	}
	return inventory.Left(ctx, client, bucket, prefix)
}
