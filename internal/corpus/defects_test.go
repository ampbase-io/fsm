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

// witness is a test of the root package, or a subtest by its full name, that fails when the defect is there, and
// what it says then with t.Error or t.Fatal itself. It is run alone, so nothing another test does or says can
// stand for it. A row has one for each way it shows, and for each backend.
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
			{"TestDeleteUnchangedLeavesReplacedObject", `expected the replacement to survive, got ""`},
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
		caught: []witness{
			{"TestStalledStartCannotCommit/owned", "the stalled START = <nil>, want ErrStartAborted"},
			{"TestStalledStartCannotCommit/unowned", "the stalled START = <nil>, want ErrStartAborted"},
		},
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
		caught: []witness{
			{"TestTakeLockPropagatesAnUnreadableManifest", "an unreadable manifest was reported as a live run"},
		},
	},
	{
		id: "R4", from: "#57", what: "a 409 on the lock's delete fails the START",
		edits: []edit{{
			file: "objstore.go",
			old:  `case isPreconditionFailed(err), isConditionalConflict(err):`,
			new:  `case isPreconditionFailed(err):`,
		}},
		caught: []witness{
			{"TestStartRetriesALockDeleteRefusedByAConflict", "after a refused reap, got failed to delete orphaned lock"},
		},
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
		caught: []witness{
			{"TestFinishFreesTheQueueSlotWhenHistoryFails", "still holds its queue slot after a failed history write"},
		},
	},
	{
		id: "R6", from: "#96", what: "a lock over another resource's run is acted on",
		edits: []edit{{
			file: "objstore_store.go",
			old:  `want := s.lockKey(lockedRun(hold.version, m)); want != hold.key {`,
			new:  `want := s.lockKey(lockedRun(hold.version, m)); want == "" {`,
		}},
		caught: []witness{
			{"TestContradictoryLockClaimsNothing/another_action", "claimed [{{orderReq aaa}"},
			{"TestContradictoryLockClaimsNothing/another_id", "the contradictory lock was deleted"},
			{"TestContradictoryLockClaimsNothing/another_type", "claimed [{{aaa deploy}"},
			{"TestContradictoryLockClaimsNothing/the_form_of_a_queued_run", "the contradictory lock was deleted"},
			{"TestContradictoryLockRefusesStart/finished_false", "START = FSM already running"},
			{"TestContradictoryLockRefusesStart/finished_true", "START = <nil>, want the contradiction"},
			{"TestContradictoryLockRunsNoOtherFSM", `the FSM of type "gadgetReq" ran the run`},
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
		caught: []witness{
			{"TestClaimScanPassesAnUnusableManifest", "claimRuns = [], unusable manifest"},
		},
	},
	{
		id: "R8", from: "#96", what: "a run with a key too long for storage starts, and can never finish",
		edits: []edit{{
			file: "objstore_start.go",
			old:  `s.checkKeysFit(run); err != nil {`,
			new:  `s.checkKeysFit(Run{}); err != nil {`,
		}},
		caught: []witness{
			{"TestStartChecksEveryKeyOfTheRun/the_completion_entry_of_a_child", "START one byte over = <nil>, want ErrIDTooLong"},
			{"TestStartChecksEveryKeyOfTheRun/the_event", "start aborted: put object"},
			{"TestStartChecksEveryKeyOfTheRun/the_event_of_a_child", "start aborted: put object"},
			{"TestStartChecksEveryKeyOfTheRun/the_queue", "START one byte over = <nil>, want ErrIDTooLong"},
			{"TestStartChecksEveryKeyOfTheRun/the_resource_entry", "START one byte over = <nil>, want ErrIDTooLong"},
			{"TestStartRefusesAnIDItCannotFinish", "START = <nil>, want ErrIDTooLong"},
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
		edits: []edit{claimAgain, adoptAnyEpoch},
		caught: []witness{
			{"TestOutstandingClaimSpoilsNoAdoption/its_first_write_landed/cancel", "who is not running it"},
		},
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
			{"TestCommittedStartStaysCommitted/sent_again/unowned=false/claimed", "the START committed and returned"},
			{"TestCommittedStartStaysCommitted/sent_again/unowned=false/finished", "the START committed and returned"},
		},
	},
	{
		id: "R12", from: "#104", what: "Cancel and SendSignal are accepted after Shutdown",
		edits: []edit{
			{
				file: "objstore_cancel.go",
				old: `		if err := s.begin(); err != nil {
			return backoff.Permanent(err)
		}
		defer s.end()

		if !recorded {`,
				new: `		if err := s.begin(); err == nil {
			defer s.end()
		}

		if !recorded {`,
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
		caught: []witness{
			{"TestLastLeaseEpochIsNotClaimed", "the run was written over"},
		},
	},
	{
		id: "R14", from: "#110", what: "a run whose lease is lost gives its slot away while it executes",
		// Found in a re-admission, which is gone. The slot now goes with a later registration of the node.
		edits: []edit{{
			file: "objstore_node.go",
			old:  `	case s.draining(held):`,
			new:  `	case false:`,
		}},
		caught: []witness{
			{"TestRegistrationWaitsForQueuedRuns/record_expired", "registered again=true, want false"},
			{"TestRegistrationWaitsForQueuedRuns/record_fenced", "registered again=true, want false"},
			{"TestRegistrationWaitsForQueuedRuns/record_deleted", "registered again=true, want false"},
			{"TestTakeoverOfAQueuedRun/returns=true", "the node registered again meanwhile"},
			{"TestTakeoverOfAQueuedRun/returns=false", "the node registered again meanwhile"},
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
			{"TestLateAdmissionCannotLand/a_drained_roster/content=true", "the late admission was answered 200"},
			{"TestLateAdmissionCannotLand/run_by_a_peer_meanwhile/content=true", "the late admission was answered 200"},
			{"TestLateAdmissionMeetsADrainedQueue/the_body's_MD5", "the finished run is on the roster"},
			{"TestRosterNeverRepeats", "the drained roster is"},
		},
	},
	{
		id: "R16", from: "#97", what: "BoltDB: archiving a run deletes the events of one whose id holds the separator",
		edits: []edit{passSeparators},
		caught: []witness{
			{"TestBoltArchive_LeavesRunsNamedAfterAnother/the_START's_key", "the live run has 0 events"},
			{"TestBoltArchive_LeavesRunsNamedAfterAnother/the_START's_key_and_a_letter", "the live run has 0 events"},
			{"TestBoltArchive_LeavesRunsNamedAfterAnother/the_START's_key_and_a_part", "the live run has 0 events"},
		},
	},
	{
		id: "R17", from: "#97", what: "BoltDB: a resumed run takes over another run's progress",
		edits: []edit{passSeparators},
		caught: []witness{
			{"TestBoltResume_FoldsItsOwnEventsAlone", `resumes with ["created" "created" "created"]`},
		},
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
		caught: []witness{
			{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts/record:_a_FINISH_of_another_id", "<nil>; want record is not of its run"},
			{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts/record:_another_action's_FINISH", "<nil>; want record is not of its run"},
			{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts/record:_another_end_event", "<nil>; want record is not of its run"},
			{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts/record:_another_event", "<nil>; want record is not of its run"},
			{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts/record:_another_run's", "<nil>; want record is not of its run"},
			{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts/record:_another_run's_FINISH", "<nil>; want record is not of its run"},
			{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts/record:_another_run's_entry", "<nil>; want record is not of its run"},
			{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts/record:_another_start_event", "<nil>; want record is not of its run"},
			{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts/record:_another_version's_FINISH", "<nil>; want record is not of its run"},
			{"TestBoltArchive_KeepsARunWhoseRecordIsNotIts/record:_no_FINISH", "<nil>; want record is not of its run"},
		},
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
		caught: []witness{
			{"TestRunsNewestUnusableAnswers/malformed_past_the_limit", "] and no error"},
			{"TestRunsNewestUnusableAnswers/out_of_order_past_the_limit", "] and no error"},
		},
	},
	{
		id: "R20", from: "#105", what: "two entries of one run each take a place in the limit",
		edits: []edit{{
			file: "objstore_discovery.go",
			old:  `n > 0 && version.Compare(entries[n-1]) >= 0 {`,
			new:  `n > 0 && version.Compare(entries[n-1]) > 0 {`,
		}},
		caught: []witness{
			{"TestRunsRefusesAnEntryNoRunWrites/one_run_under_two_actions", "<nil>; want the entry refused"},
			{"TestRunsRefusesAnEntryNoRunWrites/one_run_under_two_actions,_no_limit", "<nil>; want the entry refused"},
			{"TestRunsRefusesAnEntryNoRunWrites/one_run_under_two_actions_on_two_pages", "<nil>; want the entry refused"},
		},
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
		caught: []witness{
			{"TestBoltRunsReturnsAKeyItCannotRead/another_action's_event", "Runs = [] and no error"},
			{"TestBoltRunsReturnsAKeyItCannotRead/another_id's_event", "Runs = [] and no error"},
			{"TestBoltRunsReturnsAKeyItCannotRead/empty_event_version", "Runs = [] and no error"},
			{"TestBoltRunsReturnsAKeyItCannotRead/no_event_version", "Runs = [] and no error"},
			{"TestBoltRunsReturnsAKeyItCannotRead/no_event_version,_separator_in_id", "Runs = [] and no error"},
			{"TestBoltRunsReturnsAKeyItCannotRead/no_version", "Runs = [] and no error"},
			{"TestBoltRunsReturnsAKeyItCannotRead/short_event_version", "Runs = [] and no error"},
			{"TestBoltRunsReturnsAKeyItCannotRead/too_few_parts", "Runs = [] and no error"},
			{"TestBoltRunsReturnsAKeyItCannotRead/unreadable_body", "Runs = [] and no error"},
		},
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
		caught: []witness{
			{"TestRPCWaitAfterHistoryExpires/bolt", "the RPC Wait of the run that halted = <nil>, internal"},
			{"TestRPCWaitAfterHistoryExpires/object", "the RPC Wait of the run that halted = <nil>, internal"},
		},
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
		caught: []witness{
			{"TestStartResumedAfterItsArchive", `the START left ["fsm/events/`},
		},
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
		caught: []witness{
			{"TestMissingManifestStopsTheRun/a_transition_that_completes", "the run never stopped"},
			{"TestMissingManifestStopsTheRun/a_transition_that_fails", "the run never stopped"},
		},
	},
	{
		id: "R26", from: "#104", what: "a claim adopts an earlier lease epoch of a lease its node lost track of, and its own write then lands",
		edits: []edit{adoptAnyEpoch},
		caught: []witness{
			{"TestOutstandingClaimSpoilsNoAdoption/a_lease_lost_track_of/cancel", "who is not running it"},
			{"TestOutstandingClaimSpoilsNoAdoption/a_lease_lost_track_of/claim_pass/queue=", "SetRunning: run lease lost"},
			{"TestOutstandingClaimSpoilsNoAdoption/a_lease_lost_track_of/claim_pass/queue=deploys", "SetRunning: run lease lost"},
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
			{"TestReview111ClaimParentAfterLostAnswer/status=403/change=true", "resumed despite lock disagreement"},
			{"TestReview111ClaimParentAfterLostAnswer/status=500/change=true", "resumed despite lock disagreement"},
		},
	},
	{
		id: "R29", from: "#111", what: "a cancel settles a run from a manifest that its lock contradicts",
		edits: []edit{{
			file: "objstore_cancel.go",
			old:  `lock, err := s.checkOwnLock(ctx, version, manifest)`,
			new:  `lock := lockHold{}`,
		}},
		caught: []witness{
			{"TestReview111CancelParent/cleared", "archived=true after cleared parent"},
			{"TestReview111CancelParent/replaced", "unrelated parent now has children"},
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
			{"TestReview111ContradictoryHistory/parent", "disagreement on parent: result=compacted"},
			{"TestReview111ContradictoryHistory/resource", "disagreement on resource: result=compacted"},
			{"TestReview111ContradictoryHistory/start", "disagreement on start: result=compacted"},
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
			{"TestReview116HistoryOnStorage404/bare404", "got history unavailable"},
			{"TestReview116HistoryOnStorage404/bucket", "got history unavailable"},
			{"TestReview116UnknownLock/bare404", "result compacted err <nil>"},
			{"TestReview116UnknownLock/bucket", "result compacted err <nil>"},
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
			{"TestRenewalPastTheDeadlineEndsTheRegistration", "want a later one"},
			{"TestReview121DeadlineBeforeCallback/late", "original acquisition still held=true"},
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
			{"TestNothingFollowsAnUnrecordedComplete/bolt/COMPLETE_first", `with "COMPLETE first" unrecorded [`},
			{"TestNothingFollowsAnUnrecordedComplete/bolt/COMPLETE_last", `with "COMPLETE last" unrecorded [`},
			{"TestNothingFollowsAnUnrecordedComplete/bolt/COMPLETE_stage", `with "COMPLETE stage" unrecorded [`},
			{"TestNothingFollowsAnUnrecordedComplete/bolt/COMPLETE_stage_1", `with "COMPLETE stage 1" unrecorded [`},
			{"TestNothingFollowsAnUnrecordedComplete/bolt/COMPLETE_stage_2", `with "COMPLETE stage 2" unrecorded [`},
			{"TestNothingFollowsAnUnrecordedComplete/object/COMPLETE_first", `with "COMPLETE first" unrecorded [`},
			{"TestNothingFollowsAnUnrecordedComplete/object/COMPLETE_last", `with "COMPLETE last" unrecorded [`},
			{"TestNothingFollowsAnUnrecordedComplete/object/COMPLETE_stage", `with "COMPLETE stage" unrecorded [`},
			{"TestNothingFollowsAnUnrecordedComplete/object/COMPLETE_stage_1", `with "COMPLETE stage 1" unrecorded [`},
			{"TestNothingFollowsAnUnrecordedComplete/object/COMPLETE_stage_2", `with "COMPLETE stage 2" unrecorded [`},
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
			{"TestRefusalAfterALostAnswer/bolt", "run failed: transition stage cannot be recorded"},
			{"TestRefusalAfterALostAnswer/object", "context deadline exceeded"}, // which may come from a read it cut off
			{"TestReview143LostThenRefused/object", "committed COMPLETE should allow progress"},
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
			{"TestReplacementMeetsAnOutstandingComplete/the_COMPLETE_lands_before_the_CANCEL_is_written", "want it told that the COMPLETE is recorded"},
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
			{"TestReview143EncodingFailure/bolt", `finalizer saw ["START first"]`},
			{"TestReview143EncodingFailure/object", `finalizer saw ["START first"]`},
		},
	},
	{
		id: "R39", from: "#143", what: "BoltDB: a dispatch made from an earlier record runs what another has recorded since",
		edits: []edit{{
			file: "store.go",
			old:  `	case progress != run.progress:`,
			new:  `	case progress != run.progress && false:`,
		}},
		caught: []witness{
			{"TestStaleDispatchRunsNothing/COMPLETE_first", `ran ["first" "stage 1" "first"]`},
			{"TestStaleDispatchRunsNothing/COMPLETE_stage_2", `ran ["first" "stage 1" "stage 2" "stage 2"]`},
			{"TestBoltSequences/seeds_from_1", `answered "ok", want "stale"`},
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
			{"TestCancelTheLastStepIgnores/bolt/a_repeated_last,_over,_by_a_peer:_false", "Wait = operator, want the run's own outcome"},
			{"TestCancelTheLastStepIgnores/bolt/the_last,_ignored,_by_a_peer:_false", "Wait = operator, want the run's own outcome"},
			{"TestCancelTheLastStepIgnores/object/a_repeated_last,_over,_by_a_peer:_false", "Wait = operator, want the run's own outcome"},
			{"TestCancelTheLastStepIgnores/object/a_repeated_last,_over,_by_a_peer:_true", "Wait = operator, want the run's own outcome"},
			{"TestCancelTheLastStepIgnores/object/the_last,_ignored,_by_a_peer:_false", "Wait = operator, want the run's own outcome"},
			{"TestCancelTheLastStepIgnores/object/the_last,_ignored,_by_a_peer:_true", "Wait = operator, want the run's own outcome"},
			{"TestLateCancel/bolt/the_last_transition,_the_owner_goes_on", "Wait = operator, want the run's own outcome"},
			{"TestLateCancel/bolt/the_last_transition,_the_owner_goes_on,_by_a_peer", "Wait = operator, want the run's own outcome"},
			{"TestLateCancel/object/the_last_transition,_the_owner_goes_on", "Wait = operator, want the run's own outcome"},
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
			{"TestReadThatFailsRefusesNothing/the_confirmation_of_a_refused_event", "1 CANCELs were appended"},
			{"TestReadThatFailsRefusesNothing/the_read_an_append_makes", "1 CANCELs were appended"},
			{"TestRefusalWaitsForTheRecord", `a read answered "run lease lost"`},
		},
	},
	{
		id: "R42", from: "#143", what: "a stalled request holds a run whose lease is gone, or that a shutdown stopped",
		edits: []edit{{
			file: "record_end.go",
			old:  `	writes, endWrites := writeContext(untilStopped)`,
			new:  `	writes, endWrites := writeContext(context.WithoutCancel(ctx))`,
		}},
		caught: []witness{
			{"TestStalledRecordEndsWithTheRun/the_append,_as_the_lease_is_lost", "the run waits for the stalled request"},
			{"TestStalledRecordEndsWithTheRun/the_append,_at_a_shutdown", "the run waits for the stalled request"},
			{"TestStalledRecordEndsWithTheRun/the_confirmation,_as_it_is_lost_too", "the run waits for the stalled request"},
			{"TestStalledRecordEndsWithTheRun/the_confirmation,_at_a_shutdown", "the run waits for the stalled request"},
		},
	},
	{
		id: "R43", from: "#143", what: "a predicate is asked once the run is canceled",
		edits: []edit{{
			file: "repeat.go",
			old: `	if err := endOf(ctx); err != nil {
		return nil, err // as for a body (newTransition)
	}
`,
			new: ``,
		}},
		caught: []witness{
			{"TestPredicateIsNotAskedOnceCanceled", "asked: true"},
		},
	},
	{
		id: "R44", from: "#143", what: "what a codec answers is taken for a word of the run loop, because the error unwraps",
		edits: []edit{{
			file: "error.go",
			old:  `func (e *UnrecordableError) Error() string {`,
			new: `func (e *UnrecordableError) Unwrap() error { return e.err }

func (e *UnrecordableError) Error() string {`,
		}},
		caught: []witness{
			{"TestEveryEndIsRecordedBeforeTheFinalizers/bolt/the_codec_aborts", "Wait = *fsm.haltError"},
			{"TestEveryEndIsRecordedBeforeTheFinalizers/bolt/the_codec_says_the_lease_is_lost", "timed out waiting for the finalizer"},
			{"TestEveryEndIsRecordedBeforeTheFinalizers/bolt/the_codec_says_the_run_is_settled", "timed out waiting for the finalizer"},
			{"TestEveryEndIsRecordedBeforeTheFinalizers/object/the_codec_aborts", "Wait = *fsm.haltError"},
			{"TestEveryEndIsRecordedBeforeTheFinalizers/object/the_codec_says_the_lease_is_lost", "timed out waiting for the finalizer"},
			{"TestEveryEndIsRecordedBeforeTheFinalizers/object/the_codec_says_the_run_is_settled", "timed out waiting for the finalizer"},
		},
	},
	{
		id: "R45", from: "#118", what: "a conditional delete that a missing bucket refuses counts as done",
		edits: []edit{{
			file: "objstore.go",
			old:  `case err == nil, isNoSuchKey(err):`,
			new:  `case err == nil, isNotFound(err):`,
		}},
		caught: []witness{
			{"TestConditionalWriteOnMissingKey", "<nil>, want the storage error"},
			{"TestLockNotDeletedByOtherNotFound/a_bare_404/finish", "0 failed lock deletes are counted"},
			{"TestLockNotDeletedByOtherNotFound/a_bare_404/start_over_a_finished_run's_lock", "START = <nil>, want the failed delete"},
			{"TestLockNotDeletedByOtherNotFound/no_such_bucket/finish", "0 failed lock deletes are counted"},
			{"TestLockNotDeletedByOtherNotFound/no_such_bucket/start_over_a_finished_run's_lock", "START = <nil>, want the failed delete"},
		},
	},
	{
		id: "R46", from: "#148", what: "a shutdown ends the lease-loss watcher and is then held up before it stops a run, which a peer takes",
		edits: []edit{{
			file: "coordinate.go",
			old:  `		case <-m.runsStopped:`,
			new:  `		case <-m.done:`,
		}, {
			file: "manager.go",
			old: `	for _, run := range running {
		run.stop(ErrShutdown)
`,
			new: `	for id, run := range running {
		m.logger.Info("shutting down fsm", versionAttr(id))
		run.stop(ErrShutdown)
`,
		}, {
			file: "manager.go",
			old: `	for id := range running {
		m.logger.Info("shutting down fsm", versionAttr(id))
`,
			new: `	for range running {
`,
		}},
		caught: []witness{
			{"TestReview148ShutdownBeforeCancel", "two handlers active before first cancellation"},
			{"TestShutdownStopsRunsAsItEndsTheWatchers/bolt", "20 of 20 runs had yet to be stopped when their watcher was gone"},
			{"TestShutdownStopsRunsAsItEndsTheWatchers/object", "20 of 20 runs had yet to be stopped when their watcher was gone"},
		},
	},
	{
		id: "R47", from: "#160", what: "a stop goes through the context a tracer returned, whose code may wait",
		edits: []edit{{
			file: "fsm.go",
			old: `	ctx = context.WithoutCancel(ctx)

	logger := m.logger.With(runAttr(run))
`,
			new: `
	logger := m.logger.With(runAttr(run))
`,
		}},
		caught: []witness{
			{"TestStopRunsNoTracerCode/shutdown/AfterFunc=false", "ending the run called Done"},
			{"TestStopRunsNoTracerCode/shutdown/AfterFunc=true", "ending the run called the stop function"},
			{"TestStopRunsNoTracerCode/lost_lease/AfterFunc=false", "ending the run called Done"},
			{"TestStopRunsNoTracerCode/lost_lease/AfterFunc=true", "ending the run called the stop function"},
			{"TestStopRunsNoTracerCode/operator_cancel/AfterFunc=false", "ending the run called Done"},
			{"TestStopRunsNoTracerCode/operator_cancel/AfterFunc=true", "ending the run called the stop function"},
		},
	},
	{
		id: "R48", from: "#160", what: "an FSM's registration, which runs the caller's code, holds the lock that stopping a run needs",
		edits: []edit{{
			file: "builder.go",
			old:  `	if _, ok := s.m.registeredFSM(fk); ok {`,
			new: `	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	if _, ok := s.m.fsms[fk]; ok {`,
		}, {
			file: "builder.go",
			old: `	s.m.mu.Lock()
	s.m.fsms[fk] = s.f
	s.m.mu.Unlock()
`,
			new: `	s.m.fsms[fk] = s.f
`,
		}},
		caught: []witness{
			{"TestRegistrationHoldsNoRunUp/lost_lease", "the run waits for the registration to be stopped"},
			{"TestRegistrationHoldsNoRunUp/shutdown", "the run waits for the registration to be stopped"},
		},
	},
	{
		id: "R49", from: "#148", what: "a run whose initializer returned a context of its own hears of no cancel, stop or lost lease",
		edits: []edit{{
			file: "fsm.go",
			old:  `			ctx = rejoin(own, init(ctx, request))`,
			new:  `			ctx = init(ctx, request)`,
		}},
		caught: []witness{
			{"TestReview148ReplacedContext", "peer started while first handler was still waiting for cancellation"},
			{"TestReplacedContextIsCanceled/bolt", "the cause: expected *CancelError, got <nil>"},
			{"TestReplacedContextIsCanceled/object", "the cause: expected *CancelError, got <nil>"},
			{"TestReplacedContextEndsWithTheRun/bolt/shutdown,_waiting", "the step's context ended with <nil>"},
			{"TestReplacedContextEndsWithTheRun/object/shutdown,_waiting", "the step's context ended with <nil>"},
			{"TestReplacedContextEndsWithTheRun/object/lost_lease,_waiting", "the step's context ended with <nil>"},
		},
	},
	{
		id: "R50", from: "#159", what: "a run is canceled, and a handler begins under an initializer's context that has yet to hear of it",
		edits: []edit{{
			file: "context.go",
			old: `	ends, cancel := context.WithCancelCause(own)
`,
			new: `	ends, cancel := context.WithCancelCause(context.Background())
	context.AfterFunc(own, func() { cancel(context.Cause(own)) })
`,
		}},
		caught: []witness{
			{"TestReview159CancelBeforeBody/bolt", "Cancel returned before next: handler calls=1"},
			{"TestReview159CancelBeforeBody/object", "Cancel returned before next: handler calls=1"},
			{"TestStepsHearOfACancelAtOnce/a_repeat_predicate_is_not_asked", "the predicate was asked"},
		},
	},
	{
		id: "R51", from: "#159", what: "a handler begins after its initializer's deadline, for which another timer has yet to fire",
		edits: []edit{{
			file: "context.go",
			old: `			select {
			case <-ends.Done():
				told()
				return
			case <-time.After(timerSkew):
			}
`,
			new: `			_ = timerSkew
			return
`,
		}},
		caught: []witness{
			{"TestNoStepBeginsBeforeTheTimer", "times with the timer yet to fire"},
		},
	},
	{
		id: "R52", from: "#159", what: "a handler begins under a context derived from one that has ended and is still telling those derived from it",
		edits: []edit{{
			file: "context.go",
			old:  `	told := func() { _ = context.Cause(ends) }`,
			new:  `	told := func() {}`,
		}},
		caught: []witness{
			{"TestNoStepBeginsWhileTheEndIsTold", "the handler began after the end"},
		},
	},
	{
		id: "R53", from: "#152", what: "a start evicts the row of a canceled run whose finish is not recorded, and the canceled run executes",
		edits: []edit{{
			file: "store.go",
			old:  `					if live, err := activeIn(tx, rs.Run); err != nil || live {`,
			new:  `					if live, err := activeIn(tx, rs.Run); err != nil && live {`,
		}},
		caught: []witness{
			{"TestSettledRunStaysSettled/a_start_of_another_action,_before_the_FINISH", "the canceled run executed"},
			{"TestSettledRunStaysSettled/a_start_of_another_action,_after_a_refused_FINISH", "the canceled run executed"},
			{"TestSettledRunStaysSettled/a_start_behind_it,_before_the_FINISH", "the canceled run executed"},
			{"TestSettledRunStaysSettled/a_start_behind_it,_after_a_refused_FINISH", "the canceled run executed"},
			{"TestStartEvictsOnlyFinishedRows", "rows of runs that are not finished: settled false"},
			{"TestBoltSequences/seeds_from_1", `answered "ok", want "settled"`},
		},
	},
	{
		id: "R54", from: "#152", what: "a resume that cannot decode a run drops its row though a dispatch waits with it, and a canceled run executes or a waiting one cannot be canceled",
		edits: []edit{{
			file: "store.go",
			old: `|| rs.State == fsmv1.RunState_RUN_STATE_COMPLETE {
		return err
	}
	rs.holders--`,
			new: `{
		return err
	}
	rs.holders = 0`,
		}},
		caught: []witness{
			{"TestSettledRunStaysSettled/a_resume_that_cannot_decode_it,_before_the_FINISH", "the canceled run executed"},
			{"TestSettledRunStaysSettled/a_resume_that_cannot_decode_it,_after_a_refused_FINISH", "the canceled run executed"},
			{"TestFailedResumeLeavesTheWaitingRun", "Cancel = FSM not found"},
			{"TestFailedResumeForgetsItsOwnRow", "the settled run was forgotten"},
			{"TestFailedResumeLeavesAnotherOnesRun", "the other Resume executes: its run was forgotten"},
			{"TestBoltSequences/seeds_from_1", `answered "not found", want "ok"`},
		},
	},
	{
		id: "R55", from: "#167", what: "a run started from a step of another run begins at that run's retries",
		edits: []edit{{
			file: "fsm.go",
			old:  `		ctx = asRun(ctx, false, 0)`,
			new:  `		ctx = withRestart(ctx, false)`,
		}},
		caught: []witness{
			{"TestNestedRunHasItsOwnRetries/bolt", "handler, at once: its initializer found 3 retries"},
			{"TestNestedRunHasItsOwnRetries/object", "handler, at once: its initializer found 3 retries"},
		},
	},
	{
		id: "R56", from: "#157", what: "a cancel that ends the stand-in for a removed transition is recorded as a plain error",
		edits: []edit{{
			file: "fsm.go",
			old:  `canceller(m.store, m.instruments, f.wCodec), cancelReason}`,
			new:  `canceller(m.store, m.instruments, f.wCodec)}`,
		}},
		caught: []witness{
			{"TestCancelMeetsARemovedTransition/bolt", "the finalizers: expected *CancelError, got context canceled"},
			{"TestCancelMeetsARemovedTransition/object", "the finalizers: expected *CancelError, got context canceled"},
		},
	},
	{
		id: "R57", from: "#171", what: "a run whose end the definition has renamed or removed ends with no FINISH",
		edits: []edit{{
			file: "fsm.go",
			old:  `			finisher:        f.finisher(),`,
			new: `			finisher: func() *transition {
				end := resource.active.Transitions[len(resource.active.Transitions)-1]
				if t, ok := f.registeredTransitions[f.transitionKey(end)]; ok {
					return t
				}
				return m.missing[R, W](f, end)
			}(),`,
		}},
		caught: []witness{
			{"TestResumeUnderAnotherDefinition/end_renamed/bolt", "the run ended with no outcome: Wait timed out and it is not executing"},
			{"TestResumeUnderAnotherDefinition/end_renamed,_its_old_name_is_a_step/bolt", "the run ended with no outcome: Wait timed out and it is not executing"},
			{"TestCancelUnderARenamedEnd/as_the_run_begins/bolt", "the run ended with no outcome: Wait timed out and it is not executing"},
			{"TestRenamedEndGivesTheQueueBack/bolt", "the run ended with no outcome: Wait timed out and it is not executing"},
			{"TestResumeUnderAnotherDefinition/end_renamed/object", "the run ended with no outcome: Wait timed out and it is not executing"},
			{"TestResumeUnderAnotherDefinition/end_renamed,_its_old_name_is_a_step/object", "the run ended with no outcome: Wait timed out and it is not executing"},
			{"TestCancelUnderARenamedEnd/as_the_run_begins/object", "the run ended with no outcome: Wait timed out and it is not executing"},
			{"TestRenamedEndGivesTheQueueBack/object", "the run ended with no outcome: Wait timed out and it is not executing"},
		},
	},
	{
		id: "R58", from: "#171", what: "a run finishes in the middle of its steps, at one whose name is the definition's end now, and executes the rest",
		edits: []edit{{
			file: "fsm.go",
			old:  `		if !ok || t.finishes {`,
			new:  `		if !ok {`,
		}},
		caught: []witness{
			{"TestResumeUnderAnotherDefinition/a_step's_old_name_is_the_end/bolt", `ran ["end second" "third"`},
			{"TestResumeUnderAnotherDefinition/a_step's_old_name_is_the_end/object", `ran ["end second" "third"`},
		},
	},
	{
		id: "R59", from: "#171", what: "a run whose finisher failed for good counts as finished, and its node keeps its lease",
		edits: []edit{{
			file: "builder.go",
			old: `			finishOrGiveUp(s.m.store),
`,
			new: ``,
		}, {
			file: "fsm.go",
			old:  `		return stepStop // only its nil, above, is an outcome`,
			new:  `		return stepNext`,
		}},
		caught: []witness{
			{"TestFinisherThatFailsForGoodGivesTheRunUp/bolt", "1 runs counted as completed, and there is no FINISH"},
			{"TestFinisherThatFailsForGoodGivesTheRunUp/object", "a live node owns the run and does not run it"},
		},
	},
	{
		id: "R60", from: "#168", what: "a resumed run begins every later transition at the retries of the one it was resumed in",
		edits: []edit{{
			file: "fsm.go",
			old:  `			if t.name != ri.retried {`,
			new:  `			if t.name != ri.retried && false {`,
		}},
		caught: []witness{
			{"TestPolicyOfTheNextTransitionStartsAfresh/bolt", `Wait = out of attempts`},
			{"TestPolicyOfTheNextTransitionStartsAfresh/object", `Wait = out of attempts`},
		},
	},
	{
		id: "R61", from: "#168", what: "the record keeps the retries of an iteration that has completed",
		edits: []edit{{
			file: "interceptor.go",
			old: `fsmv1.EventType_EVENT_TYPE_CANCEL:
		*count, *of = 0, ""
`,
			new: `fsmv1.EventType_EVENT_TYPE_CANCEL:
		_ = of
`,
		}},
		caught: []witness{
			{"TestRetriesAreTheTransitionsOwn/in_the_iteration_after_it/bolt", `found ["initializer 3" "repeated 2 3"`},
			{"TestRetriesAreTheTransitionsOwn/in_the_iteration_after_it/object", `found ["initializer 3" "repeated 2 3"`},
		},
	},
	{
		id: "R62", from: "#168", what: "a resumed run counts one failed attempt too few",
		edits: []edit{{
			file: "interceptor.go",
			old:  `		*count, *of = event.GetRetryCount()+1, event.GetState()`,
			new:  `		*count, *of = event.GetRetryCount(), event.GetState()`,
		}},
		caught: []witness{
			{"TestRetriesAreTheTransitionsOwn/in_the_transition_that_failed/bolt", `found ["initializer 2" "first 2"`},
			{"TestRetriesAreTheTransitionsOwn/in_the_transition_that_failed/object", `found ["initializer 2" "first 2"`},
		},
	},
	{
		id: "R63", from: "#168", what: "BoltDB: a dispatch made before attempts failed under another one goes on at the retries it was made from",
		edits: []edit{{
			file: "store.go",
			old:  `t != fsmv1.EventType_EVENT_TYPE_START && t != fsmv1.EventType_EVENT_TYPE_SIGNAL {`,
			new:  `t != fsmv1.EventType_EVENT_TYPE_START && t != fsmv1.EventType_EVENT_TYPE_SIGNAL && t != fsmv1.EventType_EVENT_TYPE_ERROR {`,
		}},
		caught: []witness{
			{"TestStaleDispatchRestoresNoRetries", "attempts at retries [0 1 2 3 0"},
			{"TestBoltSequences/seeds_from_1", "run 1: unfinished false with signals [], want true"},
		},
	},
	{
		id: "R64", from: "#168", what: "a first failed attempt whose error says what a placeholder does is not recorded",
		edits: []edit{{
			file: "interceptor.go",
			old:  `return lastErr != nil && lastErr.Error() == err.Error() }`,
			new:  `return lastErr == nil && err.Error() == "initial error" || lastErr != nil && lastErr.Error() == err.Error() }`,
		}},
		caught: []witness{
			{"TestFirstErrorIsRecordedWhateverItSays/saying_initial_error/bolt", "resumed at retry 0, want 1"},
			{"TestFirstErrorIsRecordedWhateverItSays/saying_initial_error/object", "resumed at retry 0, want 1"},
		},
	},
	{
		id: "R65", from: "#168", what: "BoltDB: a process whose clock is behind, or in the same millisecond, records events that sort before the run's earlier ones, and a resume repeats what the run completed",
		edits: []edit{{
			file: "store.go",
			old:  `			return s.versions.mintAfter(ulid.MustParseStrict(string(bytes.TrimPrefix(k, prefix))))`,
			new:  `			return s.versions.mint()`,
		}},
		caught: []witness{
			{"TestClockSetBackAcrossRestarts/one_after_another,_by_hours", `ran ["b 0" "c 0" "finalizer 0"], want ["c 0"`},
			{"TestClockSetBackAcrossRestarts/one_after_a_slow_one,_by_less_than_the_run_took", `ran ["b 0" "c 0" "finalizer 0"], want ["c 0"`},
			{"TestClockSetBackAcrossRestarts/failed_attempts,_by_hours", `ran ["a 2" `},
			{"TestSignalWithTheClockSetBack", "events in key order are [EVENT_TYPE_SIGNAL EVENT_TYPE_START]"},
			{"TestBoltSequences/seeds_from_1", `answered "1: ended [], first at retry 1", want "1: ended [], first at retry 2"`},
			{"TestTwoProcessesInOneMillisecond", "the run is read out of order"},
		},
	},
	{
		id: "R66", from: "#168", what: "a listing or a resume of a run whose last completed transition is none of its own breaks the process",
		edits: []edit{{
			file: "store.go",
			old: `	if i < 0 {
		return 0
	}
	if _, repeats`,
			new: `	if _, repeats`,
		}},
		caught: []witness{
			{"TestResumeAtIsAPosition", "resumeAt = -1"},
		},
	},
	{
		id: "R67", from: "#165", what: "the next transition gets what a handler answered where the interceptors returned another response or none, and what is recorded only after a restart",
		edits: []edit{{
			file: "fsm.go",
			old:  `keepReturned[R, W](untyped),`,
			new:  `untyped,`,
		}},
		caught: []witness{
			{"TestNextTransitionGetsTheReturnedResponse/its_own/bolt", "before the restart it has the handler's, want the interceptor's"},
			{"TestNextTransitionGetsTheReturnedResponse/its_own/object", "before the restart it has the handler's, want the interceptor's"},
			{"TestNextTransitionGetsTheReturnedResponse/none/bolt", "before the restart it has the handler's, want the first transition's"},
			{"TestNextTransitionGetsTheReturnedResponse/none/object", "before the restart it has the handler's, want the first transition's"},
			{"TestNextTransitionGetsTheReturnedResponse/an_error,_and_none_when_retried/bolt", "before the restart it has the handler's, want the first transition's"},
			{"TestNextTransitionGetsTheReturnedResponse/an_error,_and_the_repetition_is_over/object", "before the restart it has the handler's, want the first transition's"},
		},
	},
	{
		id: "R68", from: "#193", what: "a second Shutdown, after the first or beside it, panics",
		edits: []edit{{
			file: "manager.go",
			old:  `m.shutdownOnce.Do(func() { m.shutdown(timeout) })`,
			new:  `m.shutdown(timeout)`,
		}},
		caught: []witness{
			{"TestShutdownAgain/bolt/after_the_first", "Shutdown panicked: close of closed channel"},
			{"TestShutdownAgain/bolt/at_the_same_time", "Shutdown panicked: close of closed channel"},
			{"TestShutdownAgain/object/after_the_first", "Shutdown panicked: close of closed channel"},
			{"TestShutdownAgain/object/at_the_same_time", "Shutdown panicked: close of closed channel"},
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

// roster is every row there has been, in order, with the pull request it is from. It is written by hand and apart
// from the rows: a line is added with each new row, with " waits" while its fix is not in this tree, and none is
// ever taken out or put back to waiting.
const roster = `
R1 #57
R2 #57
R3 #57
R4 #57
R5 #57
R6 #96
R7 #96
R8 #96
R9 #104
R10 #104
R11 #104
R12 #104
R13 #104
R14 #110
R15 #110
R16 #97
R17 #97
R18 #97
R19 #105
R20 #105
R21 #105
R22 #120
R23 #124
R24 #121
R25 #104
R26 #104
R27 #111
R28 #111
R29 #111
R30 #111
R31 #111
R32 #116
R33 #121
R34 #121
R35 #143
R36 #143
R37 #143
R38 #143
R39 #143
R40 #143
R41 #143
R42 #143
R43 #143
R44 #143
R45 #118
R46 #148
R47 #160
R48 #160
R49 #148
R50 #159
R51 #159
R52 #159
R53 #152
R54 #152
R55 #167
R56 #157
R57 #171
R58 #171
R59 #171
R60 #168
R61 #168
R62 #168
R63 #168
R64 #168
R65 #168
R66 #168
R67 #165
R68 #193
`
