package corpus

// defect is one row of the corpus.
type defect struct {
	id string

	// from is the pull request the defect was found in.
	from string

	// what is the defect, in a sentence.
	what string

	// waits names the pull request whose fix is not in this tree. Such a row has no edits yet.
	waits string

	edits []edit

	caught []witness
}

// edit replaces old, which occurs once in file, with new.
type edit struct {
	file, old, new string
}

// witness is a test of the root package, or a subtest by its full name, that fails when the defect is
// there, and says why: a failure that does not say it is another failure.
type witness struct {
	test, says string
}

var defects = []defect{
	{
		id: "R1", from: "#57", what: "a finisher deletes its successor's lock",
		edits: []edit{{
			file: "objstore.go",
			old: `		IfMatch: &etag,
	}, leaderRouted)
	s.instruments.observeStorage(ctx, "delete", start, err)`,
			new: `	}, leaderRouted)
	s.instruments.observeStorage(ctx, "delete", start, err)`,
		}},
		caught: []witness{
			{"TestDeleteUnchangedLeavesReplacedObject", "expected the replacement to survive"},
			{"TestStaleEtagCannotRemoveTheSuccessorsLock", "expected the successor's lock intact"},
			{"TestStaleReleaseLeavesTheSuccessorsLock", "expected the successor's lock to survive the stale release"},
		},
	},
	{
		id: "R2", from: "#57", what: "a START that stalled commits after its lock was reaped, beside another run",
		edits: []edit{{
			file: "objstore_abort.go",
			old:  `switch err := s.createAbort(ctx, hold.version, record); {`,
			new:  `switch err := error(nil); {`,
		}},
		caught: []witness{{"TestStalledStartCannotCommit", "want ErrStartAborted"}},
	},
	{
		id: "R3", from: "#57", what: "a START that cannot read the holder's manifest says it is running",
		edits: []edit{{
			file: "objstore_store.go",
			old: `	case errors.Is(err, ErrFsmNotFound):
		return &AlreadyRunningError{Version: hold.version}`,
			new: `	case err != nil && !unusableRecord(err):
		return &AlreadyRunningError{Version: hold.version}`,
		}},
		caught: []witness{{"TestTakeLockPropagatesAnUnreadableManifest", "an unreadable manifest was reported as a live run"}},
	},
	{
		id: "R4", from: "#57", what: "a 409 on the lock's delete fails the START",
		edits: []edit{{
			file: "objstore.go",
			old:  `isPreconditionFailed(err), isConditionalConflict(err), isNoSuchKey(err):`,
			new:  `isPreconditionFailed(err), isNoSuchKey(err):`,
		}},
		caught: []witness{{"TestStartRetriesALockDeleteRefusedByAConflict", "expected the start to take the lock after a refused reap"}},
	},
	{
		id: "R5", from: "#57", what: "a failed history write keeps the queue slot",
		edits: []edit{{
			file: "objstore_store.go",
			old: `		failed(cleanupHistory, "failed to write history record", err)
`,
			new: `		failed(cleanupHistory, "failed to write history record", err)
		return
`,
		}},
		caught: []witness{{"TestFinishFreesTheQueueSlotWhenHistoryFails", "still holds its queue slot after a failed history write"}},
	},
	{
		id: "R6", from: "#96", what: "a lock over another resource's run is acted on",
		edits: []edit{{
			file: "objstore_store.go",
			old:  `want := s.lockKey(lockedRun(hold.version, m)); want != hold.key {`,
			new:  `want := s.lockKey(lockedRun(hold.version, m)); want == "" {`,
		}},
		caught: []witness{
			{"TestContradictoryLockRunsNoOtherFSM", "ran the run, and"},
			{"TestContradictoryLockRefusesStart", "want the contradiction"},
			{"TestContradictoryLockClaimsNothing", "want the run once"},
		},
	},
	{
		id: "R7", from: "#96", what: "one manifest that does not decode stops the claims of every other run",
		edits: []edit{{
			file: "objstore_store.go",
			old: `	case unusableRecord(err):
		s.reportUnusableLock(ctx, lockKey, err)
		return nil, nil
	case errors.Is(err, errAbortUnfinished):`,
			new: `	case errors.Is(err, errAbortUnfinished):`,
		}},
		caught: []witness{{"TestClaimScanPassesAnUnusableManifest", "want the good run alone"}},
	},
	{
		id: "R8", from: "#96", what: "a run with a key too long for storage starts, and can never finish",
		edits: []edit{{
			file: "objstore_start.go",
			old:  `s.checkKeysFit(run); err != nil {`,
			new:  `s.checkKeysFit(Run{}); err != nil {`,
		}},
		caught: []witness{
			{"TestStartRefusesAnIDItCannotFinish", "START = <nil>, want ErrIDTooLong"},
			{"TestStartChecksEveryKeyOfTheRun", "START one byte over = <nil>, want ErrIDTooLong"},
		},
	},
	{
		id: "R9", from: "#104", what: "a claim's later write lands after an earlier one was adopted, and fences the claimant",
		edits: []edit{claimAgain, adoptAnyEpoch},
		caught: []witness{
			{"TestOutstandingClaimSpoilsNoAdoption/its_first_write_landed/claim_pass/queue=", "SetRunning: run lease lost"},
			{"TestOutstandingClaimSpoilsNoAdoption/its_first_write_landed/claim_pass/queue=deploys", "SetRunning: run lease lost"},
		},
	},
	{
		id: "R10", from: "#104", what: "the same through a cancel's claim leaves a live node owning a run it does not hold",
		edits:  []edit{claimAgain, adoptAnyEpoch},
		caught: []witness{{"TestOutstandingClaimSpoilsNoAdoption/its_first_write_landed/cancel", "who is not running it"}},
	},
	{
		id: "R11", from: "#104", what: "a START that committed reports failure, because another node had taken the run by then",
		edits: []edit{{
			file: "objstore_start.go",
			old: `	case err == nil:
		s.startCommitted(ctx, a, manifest)`,
			new: `	case err == nil && a.r != nil && ownerOf(manifest) != s.ownerUnder(a.r):
		return cause
	case err == nil:
		s.startCommitted(ctx, a, manifest)`,
		}},
		caught: []witness{
			{"TestCommittedStartStaysCommitted/not_sent_again/unowned=false/claimed", "the START committed and returned"},
			{"TestCommittedStartStaysCommitted/not_sent_again/unowned=false/finished", "the START committed and returned"},
		},
	},
	{
		id: "R12", from: "#104", what: "Cancel and SendSignal are accepted after Shutdown",
		edits: []edit{
			{
				file: "objstore_cancel.go",
				old: `version ulid.ULID, cause error) error {
	if err := s.begin(); err != nil {
		return err
	}
	defer s.end()

	if _, err := s.liveRun(ctx, version); err != nil {`,
				new: `version ulid.ULID, cause error) error {
	if err := s.begin(); err == nil {
		defer s.end()
	}

	if _, err := s.liveRun(ctx, version); err != nil {`,
			},
			{
				file: "objstore_signal.go",
				old: `	if err := s.begin(); err != nil {
		return err
	}
	defer s.end()

	event, err := signalEvent(run, sig)`,
				new: `	if err := s.begin(); err == nil {
		defer s.end()
	}

	event, err := signalEvent(run, sig)`,
			},
		},
		caught: []witness{
			{"TestClosedStoreWritesNothing/cancel", "after Close: <nil>"},
			{"TestClosedStoreWritesNothing/signal", "after Close: <nil>"},
		},
	},
	{
		id: "R13", from: "#104", what: "a claim writes the largest lease epoch, which every later read refuses",
		edits: []edit{{
			file: "objstore_lease.go",
			old:  `	if m.GetLeaseEpoch() == maxLeaseEpoch {`,
			new:  `	if m.GetLeaseEpoch() == math.MaxInt64 {`,
		}},
		caught: []witness{{"TestLastLeaseEpochIsNotClaimed", "the run was written over"}},
	},
	{
		id: "R14", from: "#110", what: "a run whose lease is lost during a re-admission gives its slot away while it executes",
		edits: []edit{{
			file: "objstore_queue.go",
			old:  `		if s.executing(token) {`,
			new:  `		if s.holds(token) {`,
		}},
		caught: []witness{
			{"TestReadmissionMeetsLostLease/before_the_write_lands", "while the run may still be executing, want its entry"},
			{"TestReadmissionMeetsLostLease/once_it_has_landed", "while the run may still be executing, want its entry"},
		},
	},
	{
		id: "R15", from: "#110", what: "an admission given up on lands on a roster that has returned to the same bytes",
		edits: []edit{{
			file: "objstore_queue.go",
			old:  "		queue.Revision++\n",
			new:  "",
		}},
		caught: []witness{
			{"TestLateAdmissionMeetsADrainedQueue/the_body's_MD5", "the finished run is on the roster"},
			{"TestLateAdmissionCannotLand/run_by_a_peer_meanwhile/content=true", "want it refused"},
			{"TestRosterNeverRepeats", "the drained roster is"},
		},
	},
	{
		id: "R16", from: "#97", what: "BoltDB: archiving a run deletes the events of one whose id holds the separator",
		edits:  []edit{passSeparators},
		caught: []witness{{"TestBoltArchive_LeavesRunsNamedAfterAnother", "the live run has 0 events"}},
	},
	{
		id: "R17", from: "#97", what: "BoltDB: a resumed run takes over another run's progress",
		edits:  []edit{passSeparators},
		caught: []witness{{"TestBoltResume_FoldsItsOwnEventsAlone", "resumes with"}},
	},
	{
		id: "R18", from: "#97", what: "BoltDB: a run with no FINISH event takes another run's history record",
		edits: []edit{
			{
				file: "store.go",
				old:  `		if !proto.Equal(history.GetActiveEvent(), ae) {`,
				new:  `		if history == nil {`,
			},
			{
				file: "store.go",
				old: `		return checkHistory(version, &history)
	})`,
				new: `		return nil
	})`,
			},
		},
		caught: []witness{{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts", "want record is not of its run"}},
	},
	{
		id: "R19", from: "#105", what: "the newest runs are read off a page that is out of order past the limit",
		edits: []edit{{
			file: "objstore_discovery.go",
			old: `			entries = append(entries, version)
		}
		return newest == 0 || len(entries) < newest`,
			new: `			entries = append(entries, version)
			if len(entries) == newest {
				return false
			}
		}
		return true`,
		}},
		caught: []witness{{"TestRunsNewestUnusableAnswers", "and no error"}},
	},
	{
		id: "R20", from: "#105", what: "two entries of one run each take a place in the limit",
		edits: []edit{{
			file: "objstore_discovery.go",
			old:  `n > 0 && version.Compare(entries[n-1]) >= 0 {`,
			new:  `n > 0 && version.Compare(entries[n-1]) > 0 {`,
		}},
		caught: []witness{{"TestRunsRefusesAnEntryNoRunWrites", "want the entry refused"}},
	},
	{
		id: "R21", from: "#105", what: "BoltDB: an event key that cannot be read is passed over, and the answer is short",
		edits: []edit{{
			file: "store.go",
			old: `			version, id, err := eventRun(k, v)
			if err != nil {
				return err
			}`,
			new: `			version, id, err := eventRun(k, v)
			if err != nil {
				continue
			}`,
		}},
		caught: []witness{{"TestBoltRunsReturnsAKeyItCannotRead", "and no error"}},
	},
	{
		id: "R22", from: "#120", what: "the RPC Wait of a halted run fails once its history has expired",
		edits: []edit{{
			file: "admin.go",
			old: `	if err != nil && !errors.Is(err, ErrFsmNotFound) {
		return nil, s.recordError(ctx, version, err)`,
			new: `	if err != nil {
		return nil, s.recordError(ctx, version, err)`,
		}},
		caught: []witness{{"TestRPCWaitAfterHistoryExpires", "internal: failed to read the run's record"}},
	},
	{
		id: "R23", from: "#124", what: "a stalled START writes again after its abort was collected, and nothing collects what it left",
		edits: []edit{{
			file: "objstore_start.go",
			old: `aborted *startAborted) error {
`,
			new: `aborted *startAborted) error {
	if aborted.record.GetAbortCause() == fsmv1.StartAbortCause_START_ABORT_CAUSE_READER {
		return aborted
	}
`,
		}},
		caught: []witness{{"TestStartResumedAfterItsArchive", "the START left"}},
	},
	{
		id: "R24", from: "#121", what: "a node registers again while its stopped runs return, and a peer takes them",
		edits: []edit{{
			file: "objstore_node.go",
			old:  ` && s.returning(epoch):`,
			new:  ` && false && s.returning(epoch):`,
		}},
		caught: []witness{
			{"TestRegistrationWaitsForTheRunsItStopped/still_returning", "registered again=true, want false"},
		},
	},
	{
		id: "R25", from: "#104", what: "a run whose manifest is gone is not stopped",
		edits: []edit{{
			file: "objstore_store.go",
			old: `	if errors.Is(err, ErrFsmNotFound) {
		// As for a FINISH:`,
			new: `	if errors.Is(err, ErrFsmNotFound) && token == nil {
		// As for a FINISH:`,
		}},
		caught: []witness{{"TestMissingManifestStopsTheRun", "the run never stopped"}},
	},
	{
		id: "R26", from: "#104", what: "a claim adopts an earlier lease epoch of a lease its node lost track of, and its own write then lands",
		edits: []edit{adoptAnyEpoch},
		caught: []witness{
			{"TestOutstandingClaimSpoilsNoAdoption/a_lease_lost_track_of/claim_pass/queue=", "SetRunning: run lease lost"},
			{"TestOutstandingClaimSpoilsNoAdoption/a_lease_lost_track_of/cancel", "who is not running it"},
		},
	},
	{
		id: "R27", from: "#111", what: "an archive marker spelled another way counts as the library's, and archives a run early",
		edits: []edit{{
			file: "objstore_archive.go",
			old:  `parsed); key != want {`,
			new:  `parsed); want == "" {`,
		}},
		caught: []witness{
			{"TestReview111MarkerAlias", "fresh run compacted before retention"},
		},
	},
	{
		id: "R28", from: "#111", what: "a claim resumes a run from a manifest that its lock contradicts, if that changed after the scan",
		edits: []edit{{
			file: "objstore_lease.go",
			old: `			s.reportUnusableLock(ctx, e.key, err)
		}
		return err == nil`,
			new: `			s.reportUnusableLock(ctx, e.key, err)
		}
		return true`,
		}},
		caught: []witness{
			{"TestReview111ClaimParentAfterLostAnswer", "resumed despite lock disagreement"},
		},
	},
	{
		id: "R29", from: "#111", what: "a cancel settles a run from a manifest that its lock contradicts",
		edits: []edit{{
			file: "objstore_cancel.go",
			old:  `switch err := s.checkOwnLock(ctx, version, manifest); {`,
			new:  `switch err := error(nil); {`,
		}},
		caught: []witness{
			{"TestReview111CancelParent", "unrelated parent now has children"},
		},
	},
	{
		id: "R30", from: "#111", what: "a history record that contradicts the manifest passes for the run's, and the rest is deleted",
		edits: []edit{{
			file: "objstore_archive.go",
			old:  `checkHistoryOf(manifest, history); err != nil {`,
			new:  `checkHistoryOf(manifest, history); err != nil && history == nil {`,
		}},
		caught: []witness{
			{"TestReview111ContradictoryHistory", "result=compacted"},
			{"TestReview111WrongParent", "wrote permanent completion under unrelated parent"},
		},
	},
	{
		id: "R31", from: "#111", what: "the age of the oldest due marker is lost when a pass wraps round",
		edits: []edit{{
			file: "objstore_archive.go",
			old: `			pass.oldest = later
`,
			new: `			pass.oldest = min(later, 0)
`,
		}},
		caught: []witness{
			{"TestReview111OldestDueAfterWrap", "oldest_due=0"},
		},
	},
	{
		id: "R32", from: "#116", what: "any 404 is taken for an object that is not there",
		edits: []edit{{
			file: "objstore.go",
			old:  `if isNoSuchKey(err) {`,
			new:  `if isNotFound(err) {`,
		}},
		caught: []witness{
			{"TestReview116UnknownLock", "result compacted"},
			{"TestReview116HistoryOnStorage404", "expected storage error for a known terminal run"},
		},
	},
	{
		id: "R33", from: "#121", what: "a renewal answered past the deadline extends a registration whose runs had to stop",
		edits: []edit{{
			file: "objstore_node.go",
			old:  `s.registration == nil || !time.Now().Before(s.registration.until) {`,
			new:  `s.registration == nil {`,
		}},
		caught: []witness{
			{"TestReview121DeadlineBeforeCallback/late", "original acquisition still held=true"},
			{"TestRenewalPastTheDeadlineEndsTheRegistration", "want a later one"},
		},
	},
	{
		id: "R34", from: "#121", what: "a lease of a few nanoseconds makes the heartbeat period zero, which panics",
		edits: []edit{{
			file: "objstore.go",
			old:  `max(time.Millisecond, min(10*time.Second, c.leaseTimeout()/3))`,
			new:  `min(10*time.Second, c.leaseTimeout()/3)`,
		}},
		caught: []witness{
			{"TestReview121ShortLease", "would panic in time.NewTicker"},
		},
	},
	{
		id: "R35", from: "#143", what: "a run goes on after a COMPLETE that storage did not confirm",
		edits: []edit{{
			file: "record_end.go",
			old: `		return appendRefused
	}
	return appendUnanswered
`,
			new: `		return appendRefused
	}
	return appendRecorded
`,
		}},
		caught: []witness{
			{"TestNothingFollowsAnUnrecordedComplete", "unrecorded ["},
		},
	},
	{
		id: "R36", from: "#143", what: "a refusal is final though an earlier attempt, never answered, recorded the event",
		edits: []edit{{
			file: "record_end.go",
			old: `	case recorded:
		return nil
`,
			new: `	case recorded && false:
		return nil
`,
		}},
		caught: []witness{
			{"TestReview143LostThenRefused/object", "committed COMPLETE should allow progress"},
			{"TestRefusalAfterALostAnswer/bolt", "cannot be recorded"},
		},
	},
	{
		id: "R37", from: "#143", what: "a CANCEL is recorded after the COMPLETE it replaces, whose write landed late",
		edits: []edit{{
			file: "objstore_store.go",
			old:  `		case replaced != "" && string(m.LatestEventKey) == replaced:`,
			new:  `		case replaced == "none" && string(m.LatestEventKey) == replaced:`,
		}},
		caught: []witness{
			{"TestReplacementMeetsAnOutstandingComplete", "want it told that the COMPLETE is recorded"},
		},
	},
	{
		id: "R38", from: "#143", what: "a response that does not encode ends the run with nothing recorded before its finalizers",
		edits: []edit{{
			file: "interceptor.go",
			old: `						event = cancelEvent(run, err)
						break
`,
			new: `						return resp, err
`,
		}},
		caught: []witness{
			{"TestReview143EncodingFailure", "finalizer saw [\"START first\"]"},
		},
	},
	{
		id: "R39", from: "#143", what: "BoltDB: a dispatch made from an earlier record runs what another has recorded since",
		edits: []edit{{
			file: "store.go",
			old:  `	case ends != run.ends:`,
			new:  `	case ends < run.ends:`,
		}},
		caught: []witness{
			{"TestStaleDispatchRunsNothing", "ran [\"first\" \"stage 1\" \"first\"]"},
		},
	},
	{
		id: "R40", from: "#143", what: "a cancel that the last transition ignored is the outcome here, and not after a resume",
		edits: []edit{{
			file: "fsm.go",
			old:  `	over := last && succeeded(err)`,
			new:  `	over := false && last && succeeded(err)`,
		}},
		caught: []witness{
			{"TestLateCancel", "want the run's own outcome"},
			{"TestCancelTheLastStepIgnores", "want the run's own outcome"},
		},
	},
	{
		id: "R41", from: "#143", what: "a read that failed counts as a refusal of the event",
		// Two guards, for the confirming read and for the one an append makes: both go.
		edits: []edit{{
			file: "record_end.go",
			old:  `fmt.Errorf("%w: read whether an event refused with %q is recorded: %v", errAppendUnanswered, refusal, err)`,
			new:  `fmt.Errorf("read whether an event refused with %q is recorded: %w", refusal, err)`,
		}, {
			file: "record_end.go",
			old:  `ok && op.OperationName == "GetObject" {`,
			new:  `ok && op.OperationName == "" {`,
		}},
		caught: []witness{
			{"TestReadThatFailsRefusesNothing", "1 CANCELs were appended"},
			{"TestRefusalWaitsForTheRecord", "want the event left unanswered"},
		},
	},
	{
		id: "R42", from: "#143", what: "a stalled request holds a run whose lease is gone",
		edits: []edit{{
			file: "record_end.go",
			old:  `	writes, endWrites := writeContext(untilStopped)`,
			new:  `	writes, endWrites := writeContext(context.WithoutCancel(ctx))`,
		}},
		caught: []witness{
			{"TestStalledRecordEndsWithTheRun", "the run waits for the stalled request"},
		},
	},
	{
		id: "R43", from: "#143", what: "a predicate is asked once the run is canceled",
		edits: []edit{{
			file: "repeat.go",
			old: `	if ctx.Err() != nil {
		return nil, ctx.Err() // as for a body (newTransition)
	}
`,
			new: ``,
		}},
		caught: []witness{
			{"TestPredicateIsNotAskedOnceCanceled", "asked: true"},
		},
	},
	{
		id: "R44", from: "#143", what: "what a codec answers ends the run without an outcome, because its error unwraps",
		edits: []edit{{
			file: "error.go",
			old:  `func (e *UnrecordableError) Error() string {`,
			new: `func (e *UnrecordableError) Unwrap() error { return e.err }

func (e *UnrecordableError) Error() string {`,
		}},
		caught: []witness{
			{"TestEveryEndIsRecordedBeforeTheFinalizers", "timed out waiting for the finalizer"},
		},
	},
	{
		id: "R45", from: "#118", what: "a conditional delete that a missing bucket refuses counts as done",
		edits: []edit{{
			file: "objstore.go",
			old:  `isConditionalConflict(err), isNoSuchKey(err):`,
			new:  `isConditionalConflict(err), isNotFound(err):`,
		}},
		caught: []witness{
			{"TestConditionalWriteOnMissingKey", "want the storage error"},
			{"TestLockNotDeletedByOtherNotFound", "failed lock deletes are counted, want 1"},
		},
	},
}

// passSeparators has a walk over a run's events yield whatever shares their prefix, which with an id
// or action that holds the separator is another run's. The archive and resume share the walk.
var passSeparators = edit{
	file: "store.go",
	old:  `			if isEventUnder(prefix, k) && !yield(k, v) {`,
	new:  `			if !yield(k, v) {`,
}

// claimAgain has a claim that was refused by its own earlier write send another over it.
var claimAgain = edit{
	file: "objstore_lease.go",
	old:  `			if sent != 0 && s.claimedAt(m, r, sent) {`,
	new:  `			if sent < 0 && s.claimedAt(m, r, sent) {`,
}

// adoptAnyEpoch has a claim that went unanswered take the run at whatever epoch its node owns it.
var adoptAnyEpoch = edit{
	file: "objstore_lease.go",
	old: `	switch {
	case err == nil && manifestTerminal(manifest), errors.Is(err, ErrFsmNotFound):
		return nil, cause
	case !s.installLease(r, leaseEpoch, queue):`,
	new: `	if err == nil && ownerOf(manifest) == s.ownerUnder(r) {
		leaseEpoch = manifest.GetLeaseEpoch()
	}
	switch {
	case err == nil && manifestTerminal(manifest), errors.Is(err, ErrFsmNotFound):
		return nil, cause
	case !s.installLease(r, leaseEpoch, queue):`,
}
