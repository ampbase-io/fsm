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
	"os"
	"os/signal"
	"syscall"

	"github.com/ampbase-io/fsm/internal/inventory"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := inventory.Run(ctx, os.Args[1:], os.Stdout, newClient); err != nil {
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
