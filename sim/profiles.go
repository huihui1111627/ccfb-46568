package sim

// Stock profiles. Buffer thresholds are in bytes; detection thresholds in
// ticks (one tick is 50 ns). The NIC watchdog (0.5 ms) deliberately fires
// before the fabric deadlock detector (1.5 ms), so a storming edge NIC is
// masked and recoverable while only switch-to-switch circular waits end in
// permanent isolation.
var stockProfiles = map[string]Profile{
	"tight": {
		Name: "tight", Desc: "小缓冲：XOFF 32KiB，占用低就发暂停，暂停传播范围大",
		XOffBytes:          map[int]int{P2: 32 * 1024, P3: 32 * 1024},
		XOnBytes:           map[int]int{P2: 12 * 1024, P3: 12 * 1024},
		LossyCapBytes:      map[int]int{P0: 24 * 1024, P1: 24 * 1024},
		WatchdogTicks:      10000, // 0.5 ms
		WatchdogQuietTicks: 8000,  // 0.4 ms
		DeadlockTicks:      30000, // 1.5 ms
		PauseDurTicks:      2000,  // 100 us, refreshed at half duration
	},
	"balanced": {
		Name: "balanced", Desc: "均衡：XOFF 64KiB，headroom 按链路速率/长度预留",
		XOffBytes:          map[int]int{P2: 64 * 1024, P3: 64 * 1024},
		XOnBytes:           map[int]int{P2: 24 * 1024, P3: 24 * 1024},
		LossyCapBytes:      map[int]int{P0: 48 * 1024, P1: 48 * 1024},
		WatchdogTicks:      10000,
		WatchdogQuietTicks: 8000,
		DeadlockTicks:      30000,
		PauseDurTicks:      2000,
	},
	"loose": {
		Name: "loose", Desc: "大缓冲：XOFF 128KiB，暂停触发晚、持续短，代价是排队延迟",
		XOffBytes:          map[int]int{P2: 128 * 1024, P3: 128 * 1024},
		XOnBytes:           map[int]int{P2: 48 * 1024, P3: 48 * 1024},
		LossyCapBytes:      map[int]int{P0: 96 * 1024, P1: 96 * 1024},
		WatchdogTicks:      10000,
		WatchdogQuietTicks: 8000,
		DeadlockTicks:      30000,
		PauseDurTicks:      2000,
	},
}

// ProfileNames returns the stock profile identifiers in stable order.
func ProfileNames() []string { return []string{"tight", "balanced", "loose"} }

// GetProfile returns a copy of a stock profile, or the balanced one.
func GetProfile(name string) Profile {
	if p, ok := stockProfiles[name]; ok {
		return cloneProfile(p)
	}
	return cloneProfile(stockProfiles["balanced"])
}

func cloneProfile(p Profile) Profile {
	out := p
	out.XOffBytes = cloneMap(p.XOffBytes)
	out.XOnBytes = cloneMap(p.XOnBytes)
	out.LossyCapBytes = cloneMap(p.LossyCapBytes)
	return out
}

func cloneMap(m map[int]int) map[int]int {
	out := make(map[int]int, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
