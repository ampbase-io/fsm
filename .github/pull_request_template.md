## Summary

<!-- What changes, and why. -->

## Storage layout

<!-- Delete if not applicable. Does this change what is written to the bucket? If so: the storage generation it
takes, and that no other layout was ever given that number, on open branches included. -->

## Request pattern

<!-- Delete if not applicable. Do the object backend's requests change? If so: counts before and after, from a real
bucket, with the benchmark command in CLAUDE.md. Give latency only from a 1-CPU performance machine. -->

## Controls

<!-- For each fix, the test that fails when the fix is reverted. -->

## Second witness

<!-- Delete if not applicable. For each new destructive or permanent write, the independent stored record it is
checked against. Independent means another object. -->

## Both backends

<!-- New behaviour tests run on BoltDB and on the object backend. If not, why. -->

## Upgrade and mixed fleets

<!-- Delete if not applicable. Can a node on the previous version run beside this one on the same bucket? If not,
the cutover. -->

## Consumer-visible changes

<!-- The exported API with fsmtest, metrics, log attributes, RPC and proto. Or "None". -->

## TLA+ model

<!-- Delete if your base branch has no docs/spec. If the change touches a file listed in docs/spec/watched.txt, a
check needs one of two things. Compare the change with the model and move the commit in "Last compared with" in
docs/spec/README.md. Or write a line here, outside this comment: Model: unaffected — and the reason. It has to be a
paragraph of its own, with a blank line before it. -->

## Not checked

<!-- What you did not run or verify. -->

## Verify

- [ ] The full verify loop in CLAUDE.md passes in the root and in `eventbus/nats`, with `-race`
