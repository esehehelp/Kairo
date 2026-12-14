package hwpolicy

import (
	"slices"
	"testing"

	"kairo/internal/store"
)

func TestAKindMatchedForALeaseIsKeptAtTheEdgeOfItsTolerance(t *testing.T) {
	f := &fakeStore{devices: []store.PolicyDevice{gpuDevice(0.1)}, runs: map[string][]store.BenchRun{}}
	f.runs["GPU-1"] = []store.BenchRun{profileRun("bnc_1", map[string][2][2]float64{"gemm": {{0.98, 250}, {0.93, 200}}},
		map[string]store.Fingerprint{"gemm": {UtilGPUPct: 95, UtilMemPct: 62}})}
	p, c := newPolicy(f)
	use := func(mem ...float64) {
		f.device("GPU-1").Usage = store.PolicyUsage{UtilGPUPct: []float64{95, 96, 95, 96, 95}, UtilMemPct: mem}
	}
	last := func() store.PolicyDecision {
		t.Helper()
		if len(f.decisions) == 0 {
			t.Fatal("no decision")
		}
		return f.decisions[len(f.decisions)-1]
	}
	use(76, 77, 77, 76, 78)
	p.steps(c, 4)
	if d := last(); d.Basis != store.BasisProfile || !slices.Equal(d.Candidates, []string{"gemm"}) || len(f.decisions) != 1 {
		t.Fatalf("usage 15 points from gemm's: %+v (%d decisions)", d, len(f.decisions))
	}
	for i := range 6 {
		if i%2 == 0 {
			use(78, 79, 78, 78, 79)
		} else {
			use(76, 77, 77, 76, 78)
		}
		p.steps(c, 5)
	}
	if len(f.decisions) != 1 {
		t.Fatalf("usage moving between 14 and 16.4 points from gemm's changed the setting: %+v", f.decisions)
	}
	use(40, 95, 40, 95, 60)
	p.steps(c, 10)
	if len(f.decisions) != 1 {
		t.Fatalf("usage unclear for a while changed the setting: %+v", f.decisions)
	}
	use(90, 91, 90, 90, 91)
	p.steps(c, 10)
	if d := last(); d.Basis != store.BasisFallback || len(f.decisions) != 2 {
		t.Fatalf("usage 28 points from gemm's: %+v (%d decisions)", d, len(f.decisions))
	}
	use(78, 79, 78, 78, 79)
	p.steps(c, 10)
	if d := last(); d.Basis != store.BasisFallback || len(f.decisions) != 2 {
		t.Fatalf("after falling back, usage 16.4 points from gemm's is matched with the plain tolerance: %+v (%d decisions)", d, len(f.decisions))
	}
}

func TestUnclearUsageDoesNotKeepASettingThePolicyDidNotChooseForTheKind(t *testing.T) {
	f := &fakeStore{devices: []store.PolicyDevice{gpuDevice(0.1)}, runs: map[string][]store.BenchRun{}}
	f.runs["GPU-1"] = []store.BenchRun{profileRun("bnc_1", map[string][2][2]float64{"gemm": {{0.98, 250}, {0.93, 200}}},
		map[string]store.Fingerprint{"gemm": {UtilGPUPct: 95, UtilMemPct: 62}})}
	p, c := newPolicy(f)
	d := f.device("GPU-1")
	d.Usage = store.PolicyUsage{UtilGPUPct: []float64{95, 96, 95, 96, 95}, UtilMemPct: []float64{62, 63, 62, 61, 62}}
	p.steps(c, 4)
	if len(f.decisions) != 1 || f.decisions[0].Basis != store.BasisProfile {
		t.Fatalf("gemm-like usage: %+v", f.decisions)
	}
	capped := 1900
	other := store.DeviceSetting{DeviceID: "GPU-1", Owner: d.Effective.Owner, Settings: store.DeviceSettings{GraphicsClockMaxMHz: &capped}}
	d.Settings, d.Effective, d.Applied = []store.DeviceSetting{other}, &other, &other.Settings
	d.Usage = store.PolicyUsage{UtilGPUPct: []float64{40, 95, 40, 95, 60}, UtilMemPct: []float64{20, 80, 20, 80, 50}}
	p.steps(c, 10)
	if last := f.decisions[len(f.decisions)-1]; len(f.decisions) != 2 || last.Basis != store.BasisFallback {
		t.Fatalf("unclear usage over a setting the profile did not choose (a thermal cap, say) kept it: %+v", f.decisions)
	}
}
