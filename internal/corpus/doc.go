// Package corpus is the regression corpus: defects this repository has had, each as the smallest
// edit that puts it back and the tests that have to fail when it is there.
//
// It is the measure of anything that is to find such defects by itself: a checker, a simulation or a
// model that would not have found ours is not worth its keep. Nothing in the library knows of it: an edit
// is compiled over the source with the go command's -overlay flag, so no build tag, hook or copy of the
// tree is needed.
//
//	go test ./internal/corpus                         // every edit still applies, every top-level test exists
//	go test ./internal/corpus -reintroduce            // and every defect is caught (-parallel: how many at once)
//	go test ./internal/corpus -reintroduce -run 'TestCorpus$/^R7$'
//
// The first command knows a witness only by its top-level test. A subtest has a name only once it runs, many of
// them put together from values, so one that is renamed or removed is seen by the second command alone, which CI
// runs on every pull request that changes Go code. After a change to a test that is a witness, run its row.
//
// A defect is caught when each of its witnesses, a test or subtest run alone, passes without it, and with it
// fails saying itself what the row expects. A run that did not come to its end counts for nothing, whatever
// was said by then: a panic, a timeout, an exit, a race report, a build that failed (judge). A row has a
// witness for each way its defect shows and each backend it shows on.
//
// An edit replaces text that must occur in its file exactly once. When a change to the library moves
// that text the first command fails, and the row is updated with the change: put the defect back in
// the new code, never delete the row. The roster at the end of the rows lists them again, so that none goes
// or stops being put back unseen.
package corpus
