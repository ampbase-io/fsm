Evidence for the Vergo investigation, v0.4.0. Not for merging. Go does not build what is here.

- `false-proof`: with v0.4.0, `vergo verify ./...` reports `RuleGrownKeepsItsFirst` as proved, and `go test -v .` shows that it is
  false. Fixed upstream after the release: commit 458a6f6 refuses to model it. The failing input must not be written out in any
  source there, tests included: Vergo tries the constants it finds, and then finds it.
- `tricky1.go.txt`, `tricky2.go.txt`: functions for upstream's `internal/hunt -dir`, which compares a model with compiled Go. Of
  those v0.4.0 was given (the first), `AppendSelf` alone was modelled wrongly. At 458a6f6 none of either is.
- `model`: a Quint model of a stale dispatch (R39) and the test that drives the BoltDB store by it. Copy both to the root of a
  scratch tree, `go get github.com/nickethier/vergo@v0.4.0`, and run `go test -run TestDispatchMBT .`: it passes, and fails with R39 put back.
