package inventory

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/oklog/ulid/v2"
)

var errNotDrained = errors.New("the store is not drained")

// errRefused is a run that got to its end and found something that stops the migration.
var errRefused = errors.New("the migration cannot go on from here")

// Run is the command: args are its arguments, and client makes the client it reads with.
func Run(ctx context.Context, args []string, out io.Writer, client func(context.Context, string) (*s3.Client, error)) error {
	if len(args) == 0 || args[0] != "inventory" {
		return errors.New("usage: fsmmigrate inventory [flags]")
	}

	var (
		flags    = flag.NewFlagSet("fsmmigrate inventory", flag.ContinueOnError)
		bucket   = flags.String("bucket", "", "the bucket (required)")
		prefix   = flags.String("prefix", "fsm/", "the store's key prefix")
		region   = flags.String("region", "auto", "the bucket's region")
		drained  = flags.Bool("drained", false, "succeed only if nothing is left to run, whatever a conversion would meet")
		reportTo = flags.String("report", "", "where to write the JSON report (default: a file named for the time)")
	)
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	switch {
	case flags.NArg() > 0:
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	case *bucket == "":
		return errors.New("-bucket is required")
	case strings.Trim(*prefix, "/") == "":
		return errors.New("-prefix must not be empty")
	}

	started := time.Now()
	if *reportTo == "" {
		*reportTo = "fsmmigrate-inventory-" + ulid.MustNew(ulid.Timestamp(started), ulid.DefaultEntropy()).String() + ".json"
	}
	c, err := client(ctx, *region)
	if err != nil {
		return err
	}
	b := newReader(c, *bucket, *prefix)

	src, scanErr := scan(ctx, b, started)
	if scanErr == nil && len(src.keys) == 0 {
		scanErr = fmt.Errorf("nothing is stored under %s in %s: is that the store's prefix?", b.prefix, b.name)
	}
	r := newReport(b, src, started, time.Now(), scanErr)
	if err := writeNew(*reportTo, r.write); err != nil {
		return errors.Join(scanErr, fmt.Errorf("write the report: %w", err))
	}
	r.summarize(out)
	fmt.Fprintln(out, "report:", *reportTo)

	switch {
	case scanErr != nil:
		return fmt.Errorf("the store could not be read whole: %w", scanErr)
	case *drained && !r.Drained:
		return errNotDrained
	case !*drained && r.Result != resultClean:
		return errRefused
	}
	return nil
}

// writeNew writes a file that must not be there yet: a report is evidence. It names
// resources, so it is the operator's alone to read.
func writeNew(path string, write func(io.Writer) error) (err error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if err := write(f); err != nil {
		return err
	}
	return f.Sync()
}
