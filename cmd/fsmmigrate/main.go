// Command fsmmigrate is for the one move of a bucket from storage format 1, which v0.1.x wrote, to
// format 2. docs/notes/row-11-migration.md is its design.
//
//	fsmmigrate inventory -bucket b [-prefix fsm/] [-report file]
//	fsmmigrate convert -bucket b -migration ulid [-prefix fsm/] [-apply [-resume]]
//
// inventory reads every key under the prefix, reports what a migration would meet and what stops it, and
// changes nothing. It may run beside a live fleet, whose leases it then reports.
//
// convert lists what it would write, and with -apply writes it, with every process of the store stopped. From
// its first write on there is no way back but a backup. It leaves the store marked as being migrated, which no
// worker starts on: verifying and activating it are yet to be built.
//
// Credentials and the endpoint come from the AWS SDK's environment. A read-only key is enough
// for all but -apply.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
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

// errRefused is a run that got to its end and found something that stops the migration.
var errRefused = errors.New("the migration cannot go on from here")

type newClientFunc func(ctx context.Context, region string) (*s3.Client, error)

func run(ctx context.Context, args []string, out io.Writer, client newClientFunc) error {
	if len(args) > 0 {
		switch args[0] {
		case "inventory":
			return runInventory(ctx, args[1:], out, client)
		case "convert":
			return runConvert(ctx, args[1:], out, client)
		}
	}
	return errors.New("usage: fsmmigrate inventory|convert [flags]")
}

// storeFlags is the flags that say which store a command is for.
type storeFlags struct {
	*flag.FlagSet
	bucket, prefix, region *string
}

func newStoreFlags(command string) storeFlags {
	f := flag.NewFlagSet("fsmmigrate "+command, flag.ContinueOnError)
	return storeFlags{
		FlagSet: f,
		bucket:  f.String("bucket", "", "the bucket (required)"),
		prefix:  f.String("prefix", "fsm/", "the store's key prefix"),
		region:  f.String("region", "auto", "the bucket's region"),
	}
}

// open parses the arguments and opens the store they name.
func (f storeFlags) open(ctx context.Context, args []string, client newClientFunc) (*bucketReader, error) {
	if err := f.Parse(args); err != nil {
		return nil, err
	}
	switch {
	case f.NArg() > 0:
		return nil, fmt.Errorf("unexpected argument %q", f.Arg(0))
	case *f.bucket == "":
		return nil, errors.New("-bucket is required")
	case strings.Trim(*f.prefix, "/") == "":
		return nil, errors.New("-prefix must not be empty")
	}
	c, err := client(ctx, *f.region)
	if err != nil {
		return nil, err
	}
	return &bucketReader{client: c, name: *f.bucket, prefix: strings.TrimSuffix(*f.prefix, "/") + "/"}, nil
}

// runConvert converts the store, or lists the writes that would.
func runConvert(ctx context.Context, args []string, out io.Writer, client newClientFunc) error {
	flags := newStoreFlags("convert")
	var (
		name        = flags.String("migration", "", "the migration's identifier, a ULID (required)")
		apply       = flags.Bool("apply", false, "write: without it nothing is")
		resume      = flags.Bool("resume", false, "go on with this migration, whose process has exited")
		development = flags.Bool("development", false, "accept a result no release will read, to be thrown away")
	)
	b, err := flags.open(ctx, args, client)
	if err != nil {
		return err
	}
	migration, err := canonicalVersion(*name)
	switch {
	case err != nil:
		return fmt.Errorf("-migration: %w", err)
	case *apply && targetGeneration >= firstDevelopmentGeneration && !*development:
		return fmt.Errorf("this build writes development generation %d, which no release reads and nothing converts: -development accepts that", targetGeneration)
	}

	c := &conversion{bucketWriter: &bucketWriter{bucketReader: b, dry: !*apply}, migration: migration}
	if err := c.begin(ctx, *resume); err != nil {
		return err
	}
	err = c.run(ctx)
	if c.dry {
		slices.Sort(c.writes)
		for _, write := range c.writes {
			fmt.Fprintln(out, write)
		}
	}
	if err != nil {
		return fmt.Errorf("the conversion is not finished, and goes on with -resume: %w", err)
	}
	if c.dry {
		fmt.Fprintf(out, "%d writes, none sent\n", len(c.writes))
		return nil
	}
	fmt.Fprintf(out, "%d writes. The store is converted, not verified, and not active\n", len(c.writes))
	return nil
}

// runInventory reads the store and writes its report.
func runInventory(ctx context.Context, args []string, out io.Writer, client newClientFunc) error {
	flags := newStoreFlags("inventory")
	reportTo := flags.String("report", "", "where to write the JSON report (default: a file named for the time)")
	b, err := flags.open(ctx, args, client)
	if err != nil {
		return err
	}

	started := time.Now()
	if *reportTo == "" {
		*reportTo = "fsmmigrate-inventory-" + ulid.MustNew(ulid.Timestamp(started), ulid.DefaultEntropy()).String() + ".json"
	}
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
	case r.Result != resultClean:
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
