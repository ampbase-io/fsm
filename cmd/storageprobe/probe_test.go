package main

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
)

// TestProbeAgainstFake runs both roles against the in-process fake. The fake is one region, so
// the cross-region verdicts mean nothing there; what this pins is that every check runs, reaches
// a verdict, and cleans up the keys it wrote.
func TestProbeAgainstFake(t *testing.T) {
	s3 := fake.NewS3(t)
	s := &store{client: s3.Client(), bucket: s3.Bucket()}

	server := httptest.NewServer(handler(s))
	t.Cleanup(server.Close)

	cfg := settings{
		region:     "one",
		peer:       strings.TrimPrefix(server.URL, "http://"),
		peerRegion: "two",
		mode:       "all",
		rounds:     2,
		burst:      3,
		lead:       50 * time.Millisecond,
	}
	if err := drive(context.Background(), s, cfg); err != nil {
		t.Fatalf("the probe failed against the fake: %v", err)
	}
	left, err := s.client.ListObjectsV2(context.Background(), &awss3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String("fsm-probe/"),
	})
	if err != nil {
		t.Fatalf("failed to list what the probe left: %v", err)
	}
	if n := len(left.Contents); n > 0 {
		t.Fatalf("the probe left %d objects behind, first %s", n, aws.ToString(left.Contents[0].Key))
	}
}

func TestSettingsFallBackToDefaults(t *testing.T) {
	t.Setenv("FSM_PROBE_ROUNDS", "not-a-number")
	t.Setenv("FSM_PROBE_BURST", "0")

	cfg := settingsFromEnv()
	switch {
	case cfg.rounds != 10:
		t.Fatalf("rounds %d, want the default 10 when the value does not parse", cfg.rounds)
	case cfg.burst != 12:
		t.Fatalf("burst %d, want the default 12 when the value is not positive", cfg.burst)
	case cfg.region != "here" || cfg.peerRegion != "there":
		t.Fatalf("unlabelled sides became %q and %q", cfg.region, cfg.peerRegion)
	}
}
