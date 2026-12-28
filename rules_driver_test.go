package fsm

import (
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"
)

// TestRules gives each rule random inputs, small and extreme values more often than others. It stands in for
// `vergo try` where Vergo is not installed, and is not it: a rule that passes here has been neither tried nor
// proved by Vergo.
func TestRules(t *testing.T) {
	for name, rule := range map[string]any{
		"LeaseSlotOutlivesTheGoroutine": RuleLeaseSlotOutlivesTheGoroutine, "LeaseOnlyFromInstall": RuleLeaseOnlyFromInstall,
		"LeaseExecutesOnlyHeld": RuleLeaseExecutesOnlyHeld, "LeaseRefusalChangesNothing": RuleLeaseRefusalChangesNothing,
		"ClaimLeavesAValidEpoch": RuleClaimLeavesAValidEpoch, "OwnershipIsBothOrNeither": RuleOwnershipIsBothOrNeither,
		"VacatedWaitsForTheDrain": RuleVacatedWaitsForTheDrain, "VacatedWaitsForTheDrainUnbounded": RuleVacatedWaitsForTheDrainUnbounded,
		"CanonicalVersionIsItsOwnSpelling": RuleCanonicalVersionIsItsOwnSpelling, "SegmentRoundTrips": RuleSegmentRoundTrips,
		"LockKeyRoundTrips": RuleLockKeyRoundTrips, "MarkerIsItsOwnSpelling": RuleMarkerIsItsOwnSpelling,
		"EventIsUnderItsOwnRunOnly": RuleEventIsUnderItsOwnRunOnly, "HeartbeatPeriodIsPositive": RuleHeartbeatPeriodIsPositive,
		"OutcomeRoundTrips": RuleOutcomeRoundTrips, "ErrorTextIsText": RuleErrorTextIsText,
		"CompactKeepsLockAndOutcome": RuleCompactKeepsLockAndOutcome, "ResumeGoesForward": RuleResumeGoesForward,
		"ResumeIndexIsUsable": RuleResumeIndexIsUsable, "UnrecordableSaysNothing": RuleUnrecordableSaysNothing,
	} {
		t.Run(name, func(t *testing.T) {
			f, rng := reflect.ValueOf(rule), rand.New(rand.NewPCG(1, 2))
			start := time.Now()
			const inputs = 100_000
			for i := range inputs {
				in := make([]reflect.Value, f.Type().NumIn())
				for j := range in {
					in[j] = anInput(rng, f.Type().In(j))
				}
				if !holds(f, in) {
					said := ""
					for _, v := range in {
						said += fmt.Sprintf(" %#v", v.Interface())
					}
					t.Fatalf("broken after %d inputs:%s", i+1, said)
				}
			}
			t.Logf("%d inputs in %s", inputs, time.Since(start).Round(time.Millisecond))
		})
	}
}

func holds(rule reflect.Value, in []reflect.Value) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	return rule.Call(in)[0].Bool()
}

func anInput(rng *rand.Rand, t reflect.Type) reflect.Value {
	v := reflect.New(t).Elem()
	switch t.Kind() {
	case reflect.Bool:
		v.SetBool(rng.IntN(2) == 0)
	case reflect.Int32, reflect.Int64:
		bounds := []int64{0, 1, 2, 3, math.MaxInt64, math.MaxInt64 - 1, math.MinInt64, -1}
		n := bounds[rng.IntN(len(bounds))]
		if rng.IntN(2) == 0 {
			n = rng.Int64N(1 << (1 + rng.IntN(61)))
		}
		v.SetInt(reflect.ValueOf(n).Convert(t).Int())
	case reflect.Uint8:
		v.SetUint(uint64(rng.IntN(256)))
	case reflect.String:
		pieces := []string{"", "a", "/", "#", "%2F", "%", "..", " ", "\x00", "\xff", "é", "01ARZ3NDEKTSV4RRFFQ69G5FAV", "here", "+", "?"}
		s := ""
		for range rng.IntN(4) {
			s += pieces[rng.IntN(len(pieces))]
		}
		v.SetString(s)
	case reflect.Array:
		for i := range v.Len() {
			if rng.IntN(3) > 0 {
				v.Index(i).SetUint(uint64(rng.IntN(256)))
			}
		}
	case reflect.Slice:
		for range rng.IntN(4) {
			v = reflect.Append(v, anInput(rng, t.Elem()))
		}
	default:
		panic("no input of " + t.String())
	}
	return v
}
