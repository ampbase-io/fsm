Evidence for the Vergo investigation, v0.4.0. Not for merging. Go does not build what is here.

- `false-proof`: `vergo verify ./...` reports `RuleGrownKeepsItsFirst` as proved, and `go test -v .` shows that it is false.
- `model`: a Quint model of a stale dispatch (R39) and the test that drives the BoltDB store by it. Copy both to the root of a
  scratch tree, `go get github.com/nickethier/vergo@v0.4.0`, and run `go test -run TestDispatchMBT .`: it passes, and fails with R39 put back.
