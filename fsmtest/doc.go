// Package fsmtest provides fixtures for testing code built on fsm against both storage backends
// without external services: a Backend over a temp BoltDB or an in-memory S3, helpers
// for the lease timings that make a takeover deterministic, and a polling assertion.
//
// A restart-and-resume scenario runs the same way on either backend:
//
//	func TestDeployResumes(t *testing.T) {
//		fsmtest.RunBackends(t, func(t *testing.T, b *fsmtest.Backend) {
//			m1, stop1 := b.NewManager(nil)
//			// register, start a run, let it block ...
//			stop1()
//			m2, _ := b.NewManager(nil)
//			// register again, Resume, Wait ...
//		})
//	}
//
// The fakes themselves live in the fsmtest/fake subpackage, which does not import fsm; a test
// that builds its own fsm.Config can take fake.NewS3(t).Client() and fake.NewBus() directly.
//
// Another S3 test server has to send KeyCount and IsTruncated in every ListObjectsV2 answer, an
// empty one included. If it leaves either out, fsm.New fails with "unusable answer: it does not say
// both how many keys it holds and whether there are more": it initializes a prefix only on proof
// that the prefix is empty. The S3 in fsmtest/fake sends both.
package fsmtest
