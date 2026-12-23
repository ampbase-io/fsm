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
		waits: "#124",
	},
	{
		id: "R3", from: "#57", what: "a START that cannot read the holder's manifest says it is running",
		edits: []edit{{
			file: "objstore_store.go",
			old: `	case errors.Is(err, ErrFsmNotFound):
		return &AlreadyRunningError{Version: ownerVersion}`,
			new: `	case err != nil && !unusableRecord(err):
		return &AlreadyRunningError{Version: ownerVersion}`,
		}},
		caught: []witness{{"TestTakeLockPropagatesAnUnreadableManifest", "an unreadable manifest was reported as a live run"}},
	},
	{
		id: "R4", from: "#57", what: "a 409 on the lock's delete fails the START",
		edits: []edit{{
			file: "objstore.go",
			old:  `isPreconditionFailed(err), isConditionalConflict(err), isNotFound(err):`,
			new:  `isPreconditionFailed(err), isNotFound(err):`,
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
		// Two guards, each enough to keep the run from the wrong FSM: both go.
		edits: []edit{
			{
				file: "objstore_store.go",
				old:  `want := s.lockKey(lockedRun(owner, manifest)); want != lockKey {`,
				new:  `want := s.lockKey(lockedRun(owner, manifest)); want == "" {`,
			},
			{
				file: "objstore_store.go",
				old:  "\t\"slices\"\n",
				new:  "\t\"slices\"\n\t\"strings\"\n",
			},
			{
				file: "objstore_store.go",
				old:  `return &lockEntry{action: manifest.GetAction(),`,
				new:  `return &lockEntry{action: lockKey[strings.LastIndex(lockKey, "/")+1:],`,
			},
		},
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
	case err != nil:
		return nil, err
	}`,
			new: `	case err != nil:
		return nil, err
	}`,
		}},
		caught: []witness{{"TestClaimScanPassesAnUnusableManifest", "want the good run alone"}},
	},
	{
		id: "R8", from: "#96", what: "a run with a key too long for storage starts, and can never finish",
		edits: []edit{{
			file: "objstore_store.go",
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
		waits: "#125",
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
		caught: []witness{{"TestRPCWaitAfterHistoryExpires", "internal: history event not found"}},
	},
	{
		id: "R23", from: "#124", what: "a stalled START writes again after its abort was collected, and nothing collects what it left",
		waits: "#125",
	},
	{
		id: "R24", from: "#121", what: "a node registers again while its stopped runs return, and a peer takes them",
		waits: "#121",
	},
	{
		id: "R25", from: "#104", what: "a run whose manifest is gone goes on executing",
		edits: []edit{{
			file: "objstore_store.go",
			old: `	if errors.Is(err, ErrFsmNotFound) {
		// As for a FINISH:`,
			new: `	if errors.Is(err, ErrFsmNotFound) && token == nil {
		// As for a FINISH:`,
		}},
		caught: []witness{{"TestMissingManifestStopsTheRun", "transitions executed, want the first, once"}},
	},
	{
		id: "R26", from: "#104", what: "a claim adopts an earlier lease epoch of a lease its node lost track of, and its own write then lands",
		edits: []edit{adoptAnyEpoch},
		caught: []witness{
			{"TestOutstandingClaimSpoilsNoAdoption/a_lease_lost_track_of/claim_pass/queue=", "SetRunning: run lease lost"},
			{"TestOutstandingClaimSpoilsNoAdoption/a_lease_lost_track_of/cancel", "who is not running it"},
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
