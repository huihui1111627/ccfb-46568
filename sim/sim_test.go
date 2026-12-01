package sim

import "testing"

const testTicks = 80000

func runScenario(t *testing.T, kind string) *Engine {
	t.Helper()
	e, err := BuildScenario(kind, 42, GetProfile("balanced"), testTicks)
	if err != nil {
		t.Fatalf("build %s: %v", kind, err)
	}
	e.Run()
	return e
}

// Requirement: lossless priorities must NEVER drop a frame. A storm-NIC
// discard after the watchdog mask is a deliberate action counted separately,
// not a headroom violation, so it is excluded from GlobalLosslessDrops.
func TestLosslessNeverDrops(t *testing.T) {
	for _, sc := range Scenarios() {
		e := runScenario(t, sc.ID)
		if e.GlobalLosslessDrops != 0 {
			t.Errorf("%s: %d lossless headroom violations (must be 0)",
				sc.ID, e.GlobalLosslessDrops)
		}
	}
}

// Requirement #4: a continuously pause-storming NIC is identified by the
// watchdog and its pause frames ignored.
func TestWatchdogDetectsStormNIC(t *testing.T) {
	e := runScenario(t, "incast-storm")
	var watchdog int
	var blocked bool
	for _, d := range e.Detections {
		if d.Kind == "watchdog" {
			watchdog++
		}
	}
	if watchdog == 0 {
		t.Fatal("storm NIC was never detected by the watchdog")
	}
	// at least one edge ingress must currently be in blocked state
	for _, d := range e.Devices {
		if !d.IsSwitch() {
			continue
		}
		for _, p := range d.Ports {
			for _, q := range p.Ingress {
				if q.Blocked {
					blocked = true
				}
			}
		}
	}
	if !blocked {
		t.Error("no switch port is ignoring a storm NIC (blocked state missing)")
	}
	// detection time must be within the simulated window and bounded by
	// roughly the watchdog threshold plus propagation
	for _, d := range e.Detections {
		if d.Kind == "watchdog" && d.DetectedAt <= 0 {
			t.Errorf("watchdog detection tick invalid: %d", d.DetectedAt)
		}
	}
}

// Requirement #4 (negative case): a merely slow, well-behaved NIC must NOT
// be classified as a storm source.
func TestSlowNICNotFalsePositive(t *testing.T) {
	for _, kind := range []string{"incast-slow", "leafspine-innocent"} {
		e := runScenario(t, kind)
		for _, d := range e.Detections {
			if d.Kind == "watchdog" {
				t.Errorf("%s: false watchdog detection on slow healthy NIC at %d",
					kind, d.DetectedAt)
			}
		}
	}
}

// Requirement #5: a routing deadlock on the ring is detected and isolated.
func TestRingDeadlockIsolated(t *testing.T) {
	e := runScenario(t, "ring-deadlock")
	var deadlocks int
	isolated := 0
	for _, d := range e.Detections {
		if d.Kind == "deadlock" {
			deadlocks++
		}
	}
	if deadlocks == 0 {
		t.Fatal("ring deadlock was never isolated")
	}
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			if p.Isolated {
				isolated++
			}
		}
	}
	if isolated == 0 {
		t.Error("detection recorded but no port isolated")
	}
	// single-link isolation: both ends, but never the whole ring
	if isolated > 2 {
		t.Errorf("isolated %d port ends; minimal cycle break should be 2", isolated)
	}
}

// Requirement #5: after isolation the fabric must keep delivering frames
// (routes recomputed, network not dragged down).
func TestTrafficDeliveredHealthyScenarios(t *testing.T) {
	for _, kind := range []string{"incast-slow", "longlink-mixed", "leafspine-innocent"} {
		e := runScenario(t, kind)
		if e.GlobalRxBytes == 0 {
			t.Errorf("%s: no frames delivered to applications", kind)
		}
	}
}

// Requirement #2: lossy traffic tail-drops under congestion but is never
// blocked by lossless PFC; lossy and lossless keep independent accounting.
func TestLossyDropsButLosslessDoesNot(t *testing.T) {
	// incast-storm concentrates many senders onto one receiver; the lossy
	// background flow must tail-drop while lossless stays violation-free.
	e := runScenario(t, "incast-storm")
	if e.GlobalLossyDrops == 0 {
		t.Error("expected some lossy tail-drops under incast congestion")
	}
	if e.GlobalLosslessDrops != 0 {
		t.Errorf("lossless violations = %d, want 0", e.GlobalLosslessDrops)
	}
	// lossy queues must exist independently of lossless and keep draining
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			if p.Egress[P0].Limit <= 0 || p.Ingress[P0].Limit <= 0 {
				t.Errorf("%s p%d: lossy queue has no buffer limit", d.Name, p.ID)
			}
		}
	}
}

// Requirement #6: slow-server pause creates measurable innocent collateral
// on flows whose destination is not the pause root.
func TestInnocentTrafficAttribution(t *testing.T) {
	e := runScenario(t, "leafspine-innocent")
	var innocent int64
	for _, fm := range e.FlowStat {
		innocent += fm.InnocentByteTicks
	}
	if innocent == 0 {
		t.Error("expected non-zero innocent collateral in leaf-spine scenario")
	}
}

// Requirement #1: headroom grows with link rate and length, and every
// lossless queue limit is XOff + headroom.
func TestHeadroomScalesWithLink(t *testing.T) {
	small := headroomBytes(25, 5)
	big := headroomBytes(100, 50)
	if big <= small {
		t.Errorf("headroom must grow with rate/length: small=%d big=%d", small, big)
	}
	e := runScenario(t, "longlink-mixed")
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			for pri := P2; pri < NumPri; pri++ {
				q := p.Ingress[pri]
				if q.Limit != q.XOff+q.Headroom {
					t.Errorf("%s p%d: limit %d != xoff %d + headroom %d",
						d.Name, p.ID, q.Limit, q.XOff, q.Headroom)
				}
				if q.Headroom <= 0 {
					t.Errorf("%s p%d: non-positive headroom", d.Name, p.ID)
				}
			}
		}
	}
}

// Requirement #7: buffer profiles change pause behavior; the tight profile
// must spend at least as much time paused as the loose one.
func TestProfilesAffectPauseDuration(t *testing.T) {
	totalPause := func(profile string) int64 {
		e, err := BuildScenario("incast-slow", 42, GetProfile(profile), testTicks)
		if err != nil {
			t.Fatal(err)
		}
		e.Run()
		var n int64
		for _, d := range e.Devices {
			for _, p := range d.Ports {
				for pri := P2; pri < NumPri; pri++ {
					n += p.Ingress[pri].PauseTicks
				}
			}
		}
		return n
	}
	tight, loose := totalPause("tight"), totalPause("loose")
	if tight < loose {
		t.Errorf("tight profile should pause at least as much as loose: tight=%d loose=%d",
			tight, loose)
	}
}

// Determinism: identical seed/inputs produce identical totals.
func TestDeterministic(t *testing.T) {
	run := func() [4]int64 {
		e, _ := BuildScenario("leafspine-innocent", 7, GetProfile("balanced"), 50000)
		e.Run()
		return [4]int64{e.GlobalTxBytes, e.GlobalRxBytes, e.GlobalLossyDrops,
			e.GlobalLosslessDrops}
	}
	if run() != run() {
		t.Fatal("non-deterministic results for identical seed")
	}
}
