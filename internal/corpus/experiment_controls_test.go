package corpus

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

// These are tests of the runner: what it takes for a defect caught, and what it does not. Those of judge go by
// output written here, and the others run the go command over the module in testdata/fixture.

// answer changes what the fixture's Answer returns.
func answer(is string) []edit {
	return []edit{{file: "fixture.go", old: "return 42", new: "return " + is}}
}

// TestExperiment runs the whole of an experiment, whose witness is run without the defect and with it.
func TestExperiment(t *testing.T) {
	t.Parallel()
	const wrong = "the answer is wrong"
	for _, tc := range []struct {
		name    string
		edits   []edit
		witness witness
		want    string // what the experiment is refused for, or nothing for a defect that is caught
	}{
		{"caught", answer("41"), witness{"TestSays", wrong}, ""},
		{"caught by a subtest", answer("41"), witness{"TestSiblings/other", wrong}, ""},
		{"an edit that changes nothing the test sees", answer("40 + 2"), witness{"TestSays", wrong}, "with the defect: TestSays: pass"},
		{"an edit that does not compile", answer(`"42"`), witness{"TestSays", wrong}, "with the defect: the source does not build"},
		{"another diagnostic", answer("41"), witness{"TestSaysAnother", wrong}, "without saying"},
		{"the diagnostic in a log", answer("41"), witness{"TestLogs", wrong}, "without saying"},
		{"the diagnostic of a subtest", answer("41"), witness{"TestSiblings", wrong}, "without saying"},
		{"a sibling fails", answer("41"), witness{"TestSiblings/intended", wrong}, "with the defect: TestSiblings/intended: pass"},
		{"no such test", answer("41"), witness{"TestNone", wrong}, "without the defect: TestNone did not run"},
		{"no such subtest", answer("41"), witness{"TestSiblings/none", wrong}, "without the defect: TestSiblings/none did not run"},
		{"skipped with the defect", answer("41"), witness{"TestSkips", wrong}, "with the defect: TestSkips: skip"},
		{"unsound without the defect", answer("41"), witness{"TestIsUnsound", wrong}, "without the defect: TestIsUnsound: fail"},
		{"panics once it has said it", answer("41"), witness{"TestPanics", wrong}, `ended from within, by "panic: at the disco`},
		{"a goroutine panics after it", answer("41"), witness{"TestPanicsLater/intended", wrong}, `by "panic: in the background"`},
		{"the process exits after it", answer("41"), witness{"TestExits/intended", wrong}, "TestExits did not finish"},
		{"the process is killed after it", answer("41"), witness{"TestIsKilled/intended", wrong}, `by "exit status 137"`},
		{"the run hangs after it", answer("41"), witness{"TestHangs/intended", wrong}, "test timed out"},
		{"the process exits in a way of its own", answer("43"), witness{"TestSays", wrong}, `by "exit status 3"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fixture := experiment{dir: "testdata/fixture", timeout: time.Minute}
			if tc.witness.test == "TestHangs/intended" {
				fixture.timeout = time.Second
			}
			files, err := fixture.apply(tc.edits)
			if err != nil {
				t.Fatal(err)
			}
			switch err := fixture.catches(t, files, tc.witness); {
			case tc.want == "" && err != nil:
				t.Errorf("not caught: %v", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Errorf("the experiment is judged %v, want %q", err, tc.want)
			}
		})
	}
}

// TestPackageFailsAfterItsTests covers a run without a defect whose tests all passed, and whose process did not
// end well.
func TestPackageFailsAfterItsTests(t *testing.T) {
	t.Parallel()
	fixture := experiment{dir: "testdata/fixture", timeout: time.Minute}
	files, err := fixture.apply(answer("43"))
	if err != nil {
		t.Fatal(err)
	}
	if v, err := fixture.run(t, files, "TestSiblings/intended"); err == nil {
		t.Errorf("the run is believed: %+v", v)
	}
}

// TestGoCommandThatDoesNotRun covers a go command that cannot be started, and one that is not about tests.
func TestGoCommandThatDoesNotRun(t *testing.T) {
	t.Parallel()
	for _, dir := range []string{"testdata/none", t.TempDir()} {
		if v, err := (experiment{dir: dir, timeout: time.Second}).run(t, nil, "TestSays"); err == nil {
			t.Errorf("a run in %s is believed: %+v", dir, v)
		}
	}
}

// TestWitnessRunsAlone verifies a subtest is run with those it is in, and with none beside it.
func TestWitnessRunsAlone(t *testing.T) {
	t.Parallel()
	v, err := (experiment{dir: "testdata/fixture", timeout: time.Minute}).run(t, nil, "TestSiblings/intended")
	if err != nil {
		t.Fatal(err)
	}
	if ran, want := slices.Sorted(maps.Keys(v.tests)), []string{"TestSiblings", "TestSiblings/intended"}; !slices.Equal(ran, want) {
		t.Errorf("%q ran, want %q", ran, want)
	}
}

func TestApply(t *testing.T) {
	t.Parallel()
	fixture := experiment{dir: "testdata/fixture"}
	for name, tc := range map[string]struct {
		edit edit
		want string
	}{
		"text that is not there":    {edit{"fixture.go", "return 7", "return 8"}, "has this 0 times"},
		"text that is there twice":  {edit{"fixture.go", `return "?"`, `return "!"`}, "has this 2 times"},
		"an edit that does nothing": {edit{"fixture.go", "return 42", "return 42"}, "left as it is"},
		"a file that is not there":  {edit{"none.go", "a", "b"}, "no such file"},
	} {
		if _, err := fixture.apply([]edit{tc.edit}); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want %q", name, err, tc.want)
		}
	}
	// Each edit is of what the one before it left.
	files, err := fixture.apply([]edit{{"fixture.go", "return 42", "return 41"}, {"fixture.go", "return 41", "return 40"}})
	if err != nil || !strings.Contains(files["fixture.go"], "return 40") {
		t.Errorf("two edits of one place: %v", err)
	}
}

// stream writes events as go test -json does, all of package p.
func stream(events ...event) []byte {
	var out strings.Builder
	for _, e := range events {
		if !strings.HasPrefix(e.Action, "build-") && e.Package == "" {
			e.Package = "p"
		}
		line, err := json.Marshal(e)
		if err != nil {
			panic(err)
		}
		out.Write(append(line, '\n'))
	}
	return []byte(out.String())
}

var (
	started = event{Action: "start"}
	allPass = []event{{Action: "output", Output: "PASS\n", OutputType: "frame"}, {Action: "output", Output: "ok  \tp\t0.1s\n"}, {Action: "pass"}}
	allFail = []event{{Action: "output", Output: "FAIL\n", OutputType: "frame"}, {Action: "output", Output: "FAIL\tp\t0.1s\n", OutputType: "frame"}, {Action: "fail"}}
)

// of is a test that says something as an error, if anything, and ends so.
func of(test, result, says string) []event {
	events := []event{{Action: "run", Test: test}}
	if says != "" {
		events = append(events, event{Action: "output", Test: test, Output: "    a_test.go:1: " + says + "\n", OutputType: "error"})
	}
	return append(events, event{Action: result, Test: test})
}

func all(parts ...[]event) []event { return slices.Concat(parts...) }

// TestJudge has every way in which a run is not one to believe refused, whatever its tests came to: in each of
// them the witness T/intended has failed, and said why.
func TestJudge(t *testing.T) {
	t.Parallel()
	open := []event{started, {Action: "run", Test: "T"}}
	intended, closed := of("T/intended", "fail", "the reason"), []event{{Action: "fail", Test: "T"}}
	whole := all(open, intended, closed, allFail)
	w := witness{"T/intended", "the reason"}

	v, err := judge(stream(whole...), "go: downloading a v1\n", 1)
	if err == nil {
		err = v.fails(w)
	}
	if err != nil {
		t.Fatalf("a good run: %v", err)
	}

	says := func(output string) []event { return []event{{Action: "output", Test: "T", Output: output}} }
	for name, tc := range map[string]struct {
		stream []byte
		stderr string
		exit   int
		want   string
	}{
		"no output":                      {nil, "", 1, "cut off"},
		"cut off in a line":              {stream(whole...)[:len(stream(whole...))-9], "", 1, "cut off"},
		"cut off before the end":         {stream(all(open, intended, closed, allFail[:2])...), "", 1, "the package has no end"},
		"cut off before a test ends":     {stream(all(open, intended)...), "", 1, "T did not finish"},
		"a line that is no event":        {append(stream(started), "FAIL\n"...), "", 1, "go test printed"},
		"no start":                       {stream(whole[1:]...), "", 1, "not of a package that was started"},
		"another package":                {stream(all(open, []event{{Action: "output", Package: "q"}})...), "", 1, "not of a package that was started"},
		"more after the end":             {stream(all(whole, says("late"))...), "", 1, "more after the end"},
		"a test that runs twice":         {stream(all(open, intended, intended, closed, allFail)...), "", 1, "not under way"},
		"a test that never began":        {stream(all(open, intended[1:], closed, allFail)...), "", 1, "not under way"},
		"a build that failed":            {stream(all([]event{{Action: "build-output", Output: "x.go:1: no"}, {Action: "build-fail"}, started}, allFail)...), "", 1, "does not build"},
		"a build that failed, in short":  {stream(started, event{Action: "fail", FailedBuild: "p.test"}), "", 1, "does not build"},
		"the binary's own word missing":  {stream(all(open, intended, closed, allFail[1:])...), "", 1, "did not come to its end"},
		"a package that fails by itself": {stream(all([]event{started}, of("T", "pass", ""), allFail)...), "", 1, "0 tests failed"},
		"a package that passes for all":  {stream(all(open, intended, closed, allPass)...), "", 0, "2 tests failed"},
		"all pass, with exit status 1":   {stream(all([]event{started}, of("T", "pass", ""), allPass)...), "", 1, "exit status 1"},
		"all pass, and the binary fails": {stream(all([]event{started}, of("T", "pass", ""), allFail[:1], allPass[1:])...), "", 0, "the test binary says fail"},
		"all pass, and the package not":  {stream(all([]event{started}, of("T", "pass", ""), allPass[:1], allFail[1:])...), "", 0, "the package fail"},
		"one fails, the binary passes":   {stream(all(open, intended, closed, allPass[:1], allFail[1:])...), "", 1, "the test binary says pass"},
		"one fails, the package passes":  {stream(all(open, intended, closed, allFail[:1], allPass[1:])...), "", 1, "the package pass"},
		"an exit status of 0":            {stream(whole...), "", 0, "exit status 0"},
		"an exit status of 2":            {stream(whole...), "", 2, "exit status 2"},
		"the go command complains":       {stream(whole...), "go: no such tool\n", 1, "no such tool"},
		"a panic":                        {stream(all(open, intended, says("panic: no [recovered]\n"), closed, allFail)...), "", 1, "ended from within"},
		"a timeout":                      {stream(all(open, intended, says("panic: test timed out after 3m0s\n"), closed, allFail)...), "", 1, "ended from within"},
		"a fatal error":                  {stream(all(open, intended, says("fatal error: concurrent map writes\n"), closed, allFail)...), "", 1, "ended from within"},
		"a signal":                       {stream(all(open, intended, says("signal: killed\n"), closed, allFail)...), "", 1, "ended from within"},
		"a race report":                  {stream(all(open, intended, says("WARNING: DATA RACE\n"), closed, allFail)...), "", 1, "ended from within"},
	} {
		if v, err := judge(tc.stream, tc.stderr, tc.exit); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %+v, %v, want %q", name, v, err, tc.want)
		}
	}
}

// TestWitnessIsJudgedByItself covers what a run that can be believed says of one witness.
func TestWitnessIsJudgedByItself(t *testing.T) {
	t.Parallel()
	w := witness{"T/intended", "the reason"}
	parent, failed, passed := []event{{Action: "run", Test: "T"}}, []event{{Action: "fail", Test: "T"}}, []event{{Action: "pass", Test: "T"}}
	sibling := of("T/sibling", "fail", "the reason")
	log := event{Action: "output", Test: "T/intended", Output: "    a_test.go:1: the reason\n"}
	for name, tc := range map[string]struct {
		tests []event
		exit  int
		fails string // why the witness is not taken for one that failed; nothing if it is
	}{
		"fails and says it":                 {all(parent, of("T/intended", "fail", "the reason"), failed), 1, ""},
		"passes, and a sibling says it":     {all(parent, of("T/intended", "pass", ""), sibling, failed), 1, "T/intended: pass"},
		"fails, and a sibling says it":      {all(parent, of("T/intended", "fail", "a set-up"), sibling, failed), 1, "without saying"},
		"fails, and its parent says it":     {all(parent, of("T/intended", "fail", ""), of("T", "fail", "the reason")[1:]), 1, "without saying"},
		"fails, and a child says it":        {all(parent, []event{{Action: "run", Test: "T/intended"}}, of("T/intended/child", "fail", "the reason"), []event{{Action: "fail", Test: "T/intended"}}, failed), 1, "without saying"},
		"fails, and only logs it":           {all(parent, []event{{Action: "run", Test: "T/intended"}, log, {Action: "fail", Test: "T/intended"}}, failed), 1, "without saying"},
		"is skipped, and a sibling fails":   {all(parent, of("T/intended", "skip", ""), sibling, failed), 1, "T/intended: skip"},
		"does not run, and a sibling fails": {all(parent, sibling, failed), 1, "did not run"},
		"passes with all":                   {all(parent, of("T/intended", "pass", ""), passed), 0, "T/intended: pass"},
	} {
		end := allFail
		if tc.exit == 0 {
			end = allPass
		}
		v, err := judge(stream(all([]event{started}, tc.tests, end)...), "", tc.exit)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if err := v.fails(w); (err == nil) != (tc.fails == "") || err != nil && !strings.Contains(err.Error(), tc.fails) {
			t.Errorf("%s: taken for %v, want %q", name, err, tc.fails)
		}
		if err := v.passes(w); (err == nil) != (tc.exit == 0) {
			t.Errorf("%s: as a run without the defect it is %v", name, err)
		}
	}
	// A second line of an error is of it, and can be what is looked for.
	v, err := judge(stream(all([]event{started}, parent, []event{
		{Action: "run", Test: "T/intended"},
		{Action: "output", Test: "T/intended", Output: "    a_test.go:1: first\n", OutputType: "error"},
		{Action: "output", Test: "T/intended", Output: "        the reason\n", OutputType: "error-continue"},
		{Action: "fail", Test: "T/intended"},
	}, failed, allFail)...), "", 1)
	if err == nil {
		err = v.fails(w)
	}
	if err != nil {
		t.Errorf("an error of two lines: %v", err)
	}
}

func TestOnlySelectsOne(t *testing.T) {
	t.Parallel()
	if got, want := only("TestA/b(c).d/e"), `^TestA$/^b\(c\)\.d$/^e$`; got != want {
		t.Errorf("the pattern is %s, want %s", got, want)
	}
}

// TestRosterHoldsTheRows verifies no row can go, wait again or change its number with the rows alone.
func TestRosterHoldsTheRows(t *testing.T) {
	t.Parallel()
	last := len(defects) - 1
	row := func(id, from string) defect {
		return defect{id: id, from: from, edits: []edit{{}}, caught: []witness{{"T", "a"}}}
	}
	next := fmt.Sprintf("R%d", len(defects)+1)
	for name, tc := range map[string]struct {
		change func(rows []defect) []defect
		adds   string // to the roster
		want   string // nothing if the change is one to make
	}{
		"nothing changes":          {func(rows []defect) []defect { return rows }, "", ""},
		"the last row goes":        {func(rows []defect) []defect { return rows[:last] }, "", "there is no such row"},
		"a row in the middle goes": {func(rows []defect) []defect { return slices.Delete(rows, 20, 21) }, "", "the roster has"},
		"a row waits again": {func(rows []defect) []defect {
			rows[last] = defect{id: rows[last].id, from: rows[last].from, waits: "#1"}
			return rows
		}, "", "waits"},
		"a row is another's": {func(rows []defect) []defect { rows[3].from = "#1"; return rows }, "", "R4 #1"},
		"two rows change places": {func(rows []defect) []defect {
			rows[3], rows[4] = rows[4], rows[3]
			return rows
		}, "", "want R4"},
		"a row has no witness":       {func(rows []defect) []defect { rows[3].caught = nil; return rows }, "", "0 witnesses"},
		"a row has no edit":          {func(rows []defect) []defect { rows[3].edits = nil; return rows }, "", "0 edits"},
		"a witness may say anything": {func(rows []defect) []defect { rows[3].caught = []witness{{"T", ""}}; return rows }, "", "any reason"},
		"a witness is there twice":   {func(rows []defect) []defect { rows[3].caught = []witness{{"T", "a"}, {"T", "b"}}; return rows }, "", "there twice"},
		"a new row is not listed":    {func(rows []defect) []defect { return append(rows, row(next, "#1")) }, "", "not in the roster"},
		"a new row is listed":        {func(rows []defect) []defect { return append(rows, row(next, "#1")) }, next + " #1\n", ""},
		"a new row waits": {func(rows []defect) []defect {
			return append(rows, defect{id: next, from: "#1", waits: "#2"})
		}, next + " #1 waits\n", ""},
	} {
		if err := checkRoster(tc.change(slices.Clone(defects)), roster+tc.adds); (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want %q", name, err, tc.want)
		}
	}
}
