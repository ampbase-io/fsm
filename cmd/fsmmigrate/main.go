// Command fsmmigrate reads a store of storage format 1, which v0.1.x wrote, before its users move to format 2
// on another prefix. docs/notes/row-11-migration.md is the procedure.
//
//	fsmmigrate inventory -bucket b [-prefix fsm/] [-report file] [-drained]
//
// inventory reads every key under the prefix, says whether the store is drained and what converting it in place
// would meet, and changes nothing. It may run beside a live fleet. With -drained it succeeds only over a store
// with nothing left to run, and whatever else it found does not count.
//
// Credentials and the endpoint come from the AWS SDK's environment. A read-only key is enough.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/oklog/ulid/v2"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], os.Stdout, newClient); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "fsmmigrate:", err)
		}
		os.Exit(1)
	}
}

func newClient(ctx context.Context, region string) (*s3.Client, error) {
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
	if err != nil {
		return nil, fmt.Errorf("load AWS config: %w", err)
	}
	return s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = true }), nil
}

var errNotDrained = errors.New("the store is not drained")

// errRefused is a run that got to its end and found something that stops the migration.
var errRefused = errors.New("the migration cannot go on from here")

func run(ctx context.Context, args []string, out io.Writer, client func(context.Context, string) (*s3.Client, error)) error {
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
	b := &bucketReader{client: c, name: *bucket, prefix: strings.TrimSuffix(*prefix, "/") + "/"}

	src, scanErr := scan(ctx, b, started)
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
