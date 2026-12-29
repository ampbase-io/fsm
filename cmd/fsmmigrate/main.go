// Command fsmmigrate is for the one move of a bucket from storage format 1, which v0.1.x wrote, to
// format 2. docs/notes/row-11-migration.md is its design.
//
//	fsmmigrate inventory -bucket b [-prefix fsm/] [-report file] [-migration ulid -out file] [-compare file]
//	fsmmigrate convert -bucket b -migration ulid [-prefix fsm/] [-apply -inventory file | -apply -resume]
//	fsmmigrate verify -bucket b -inventory file [-prefix fsm/] [-report file]
//	fsmmigrate activate -bucket b -verified file -approved file [-excluded n] [-prefix fsm/]
//
// inventory reads every key under the prefix, reports what a migration would meet and what stops it, and
// changes nothing. It may run beside a live fleet, whose leases it then reports. With -out it writes the source
// inventory that the conversion is held to, and only of a store with nothing left to resolve. With -compare it holds
// the store to an inventory written before: a copy of it, in another bucket, may be compared too.
//
// convert lists what it would write, and with -apply writes it, with every process of the store stopped. From
// its first write on there is no way back but a backup. It leaves the store marked as being migrated, which no
// worker starts on.
//
// verify reads a converted store whole and holds it to the source inventory. It changes nothing.
//
// activate lets workers start on a store that verify has passed and storageprobe has approved, by one write.
//
// Credentials and the endpoint come from the AWS SDK's environment. A read-only key is enough
// for all but -apply.
package main

import (
	"cmp"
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
		case "verify":
			return runVerify(ctx, args[1:], out, client)
		case "activate":
			return runActivate(ctx, args[1:], out, client)
		}
	}
	return errors.New("usage: fsmmigrate inventory|convert|verify|activate [flags]")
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
		heldTo      = flags.String("inventory", "", "the source inventory; -apply needs it to begin")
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
	case *apply && !*resume && *heldTo == "":
		return errors.New("-apply begins a migration only from its source inventory: -inventory")
	}

	c := &conversion{bucketWriter: &bucketWriter{bucketReader: b, dry: !*apply}, migration: migration}
	if *heldTo != "" {
		if c.inventory, err = readInventory(*heldTo); err != nil {
			return err
		}
		if of := c.inventory.header; of.Migration != *name || of.Bucket != b.name {
			return fmt.Errorf("the inventory is of migration %s and bucket %s", of.Migration, of.Bucket)
		}
	}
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
	var (
		reportTo  = flags.String("report", "", reportUsage)
		outTo     = flags.String("out", "", "where to write the source inventory")
		migration = flags.String("migration", "", "the identifier of the migration the inventory is for, a ULID")
		compareTo = flags.String("compare", "", "an inventory the store has to be the same as")
	)
	b, err := flags.open(ctx, args, client)
	if err != nil {
		return err
	}
	if (*outTo == "") != (*migration == "") {
		return errors.New("-out and -migration go together")
	}
	if *migration != "" {
		version, err := canonicalVersion(*migration)
		if err != nil {
			return fmt.Errorf("-migration: %w", err)
		}
		if at := ulid.Time(version.Time()); at.After(time.Now()) {
			return fmt.Errorf("-migration: %s is of %s, which is yet to come", *migration, at.UTC().Format(time.RFC3339))
		}
	}
	if err := areNew(*outTo, *reportTo); err != nil {
		return err
	}
	var held *inventory
	if *compareTo != "" {
		if held, err = readInventory(*compareTo); err != nil {
			return err
		}
	}

	started := time.Now()
	src, scanErr := scan(ctx, b, started)
	if scanErr == nil && held != nil {
		src.compare(b, held)
	}
	r := newReport(b, src, started, time.Now(), scanErr)
	if err := keepReport(out, *reportTo, "inventory", r); err != nil {
		return errors.Join(scanErr, err)
	}

	switch {
	case scanErr != nil:
		return fmt.Errorf("the store could not be read whole: %w", scanErr)
	case r.Result != resultClean:
		return errRefused
	case *outTo == "":
		return nil
	}
	if err := writeNew(*outTo, src.inventory(b, *migration).write); err != nil {
		return fmt.Errorf("write the inventory: %w", err)
	}
	fmt.Fprintln(out, "inventory:", *outTo)
	return nil
}

// runVerify holds a converted store to its source inventory.
func runVerify(ctx context.Context, args []string, out io.Writer, client newClientFunc) error {
	flags := newStoreFlags("verify")
	reportTo := flags.String("report", "", reportUsage)
	heldTo := flags.String("inventory", "", "the source inventory (required)")
	b, err := flags.open(ctx, args, client)
	if err != nil {
		return err
	}
	if err := areNew(*reportTo); err != nil {
		return err
	}
	inv, err := readInventory(*heldTo)
	if err != nil {
		return fmt.Errorf("without its source inventory a store cannot be verified: %w", err)
	}

	r := verify(ctx, b, inv)
	if err := keepReport(out, *reportTo, "verify", r); err != nil {
		return err
	}
	switch r.Result {
	case resultVerified:
		return nil
	case resultIncomplete:
		return fmt.Errorf("the store could not be verified: %s", r.Error)
	}
	return errRefused
}

// runActivate makes a converted store one that workers start on.
func runActivate(ctx context.Context, args []string, out io.Writer, client newClientFunc) error {
	flags := newStoreFlags("activate")
	var (
		verified    = flags.String("verified", "", "the report of verify (required)")
		approved    = flags.String("approved", "", "the report of storageprobe (required)")
		excluded    = flags.Int("excluded", 0, "how many excluded versions you accept, as verify counts them")
		development = flags.Bool("development", false, "accept a store no release will read, to be thrown away")
	)
	b, err := flags.open(ctx, args, client)
	if err != nil {
		return err
	}
	if targetGeneration >= firstDevelopmentGeneration && !*development {
		return fmt.Errorf("this build is of development generation %d, which no release reads: -development accepts that", targetGeneration)
	}
	a := &activation{
		bucketWriter: &bucketWriter{bucketReader: b}, verified: &verifyReport{}, approved: &probeReport{},
		tool: toolCommit(), acknowledged: *excluded, development: *development,
	}
	if err := errors.Join(readReport(*verified, a.verified), readReport(*approved, a.approved)); err != nil {
		return err
	}
	if err := a.run(ctx); err != nil {
		return fmt.Errorf("not activated: %w", err)
	}
	fmt.Fprintln(out, "The store is active. Revoke the migration key before a worker starts")
	return nil
}

const reportUsage = "where to write the JSON report (default: a file named for the time)"

// keepReport stores a report before it says anything of it.
func keepReport(out io.Writer, path, command string, r interface {
	write(io.Writer) error
	summarize(io.Writer)
}) error {
	if path == "" {
		path = "fsmmigrate-" + command + "-" + ulid.Make().String() + ".json"
	}
	if err := writeNew(path, r.write); err != nil {
		return fmt.Errorf("write the report: %w", err)
	}
	r.summarize(out)
	fmt.Fprintln(out, "report:", path)
	return nil
}

// areNew says before the work that a file is there already, which writeNew would only after it.
func areNew(paths ...string) error {
	for _, path := range paths {
		if path == "" {
			continue
		}
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%s is there already, and is not written over: %w", path, cmp.Or(err, os.ErrExist))
		}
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
