// Package web hosts the single-process HTTP server that runs simulations
// and streams their state to the browser UI.
package web

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"

	"pfcnet/sim"
)

// Server owns the currently loaded engine and a mutex guarding it. All
// simulation and network components remain in this one process.
type Server struct {
	mu       sync.Mutex
	engine   *sim.Engine
	scenario string
	profile  string
	seed     int64
	ticks    int64
	running  bool
	speed    int // steps per API tick
}

// NewServer builds a server preloaded with one scenario/profile.
func NewServer(scenario, profile string, seed, ticks int64) *Server {
	return &Server{
		scenario: scenario, profile: profile, seed: seed,
		ticks: ticks, speed: 1,
	}
}

func (s *Server) loadLocked() error {
	e, err := sim.BuildScenario(s.scenario, s.seed, sim.GetProfile(s.profile), s.ticks)
	if err != nil {
		return err
	}
	s.engine = e
	return nil
}

// Routes registers every HTTP endpoint.
func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("/api/scenarios", s.handleScenarios)
	mux.HandleFunc("/api/profiles", s.handleProfiles)
	mux.HandleFunc("/api/state", s.handleState)
	mux.HandleFunc("/api/control", s.handleControl)
	mux.HandleFunc("/api/compare", s.handleCompare)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("encode: %v", err)
	}
}

func (s *Server) handleScenarios(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, sim.Scenarios())
}

func (s *Server) handleProfiles(w http.ResponseWriter, r *http.Request) {
	type p struct {
		Name string      `json:"name"`
		Desc string      `json:"desc"`
		Body sim.Profile `json:"body"`
	}
	out := []p{}
	for _, name := range sim.ProfileNames() {
		prof := sim.GetProfile(name)
		out = append(out, p{Name: name, Desc: prof.Desc, Body: prof})
	}
	writeJSON(w, out)
}

// handleControl actions: reset, step, run, pause, configure.
func (s *Server) handleControl(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Action   string `json:"action"`
		Scenario string `json:"scenario"`
		Profile  string `json:"profile"`
		Seed     int64  `json:"seed"`
		Ticks    int64  `json:"ticks"`
		Steps    int    `json:"steps"`
		Speed    int    `json:"speed"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && err.Error() != "EOF" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch req.Action {
	case "configure":
		if req.Scenario != "" {
			s.scenario = req.Scenario
		}
		if req.Profile != "" {
			s.profile = req.Profile
		}
		if req.Seed != 0 {
			s.seed = req.Seed
		}
		if req.Ticks != 0 {
			s.ticks = req.Ticks
		}
		if err := s.loadLocked(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.running = false
	case "reset":
		if err := s.loadLocked(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.running = false
	case "run":
		s.running = true
		if req.Speed > 0 {
			s.speed = req.Speed
		}
	case "pause":
		s.running = false
	case "step":
		if s.engine == nil {
			_ = s.loadLocked()
		}
		n := req.Steps
		if n <= 0 {
			n = 1
		}
		for i := 0; i < n && s.engine.Tick < s.engine.MaxTicks; i++ {
			s.engine.Step()
		}
	case "speed":
		if req.Speed > 0 {
			s.speed = req.Speed
		}
	}
	writeJSON(w, map[string]any{"ok": true})
}

// handleState advances the running engine a bounded number of steps then
// returns a full snapshot. Polling this endpoint drives the live UI.
func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.engine == nil {
		if err := s.loadLocked(); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	if s.running {
		n := s.speed
		if n <= 0 {
			n = 1
		}
		for i := 0; i < n && s.engine.Tick < s.engine.MaxTicks; i++ {
			s.engine.Step()
		}
		if s.engine.Tick >= s.engine.MaxTicks {
			s.running = false
		}
	}
	writeJSON(w, s.engine.Snapshot(s.running, s.scenario))
}

// CompareRow is one profile's aggregate outcome for the comparison view.
type CompareRow struct {
	Profile            string  `json:"profile"`
	RxBytes            int64   `json:"rxBytes"`
	LossyDrops         int64   `json:"lossyDrops"`
	WatchdogDrops      int64   `json:"watchdogDrops"`
	LosslessDrops      int64   `json:"losslessDrops"`
	TotalPauseTicks    int64   `json:"totalPauseTicks"`
	MaxPauseHold       int     `json:"maxPauseHold"`
	IsolatedPorts      int     `json:"isolatedPorts"`
	WatchdogDetections int     `json:"watchdogDetections"`
	DeadlockDetections int     `json:"deadlockDetections"`
	InnocentByteTicks  int64   `json:"innocentByteTicks"`
	ThroughputGbps     float64 `json:"throughputGbps"`
}

// handleCompare runs the same scenario/seed under every profile to
// completion and returns side-by-side aggregate metrics (requirement #7).
func (s *Server) handleCompare(w http.ResponseWriter, r *http.Request) {
	scenario := s.scenario
	seed := s.seed
	ticks := s.ticks
	if v := r.URL.Query().Get("scenario"); v != "" {
		scenario = v
	}
	rows := []CompareRow{}
	for _, name := range sim.ProfileNames() {
		e, err := sim.BuildScenario(scenario, seed, sim.GetProfile(name), ticks)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		e.Run()
		var pauseTicks int64
		var maxHold int
		isolated := 0
		for _, d := range e.Devices {
			for _, p := range d.Ports {
				if p.Isolated {
					isolated++
				}
				for pri := sim.P2; pri < sim.NumPri; pri++ {
					q := p.Ingress[pri]
					pauseTicks += q.PauseTicks
					if q.MaxHoldTicks > maxHold {
						maxHold = q.MaxHoldTicks
					}
				}
			}
		}
		wd, dl := 0, 0
		for _, det := range e.Detections {
			switch det.Kind {
			case "watchdog":
				wd++
			case "deadlock":
				dl++
			}
		}
		elapsedSec := float64(ticks) * float64(sim.TickNS) / 1e9
		rows = append(rows, CompareRow{
			Profile: name, RxBytes: e.GlobalRxBytes, LossyDrops: e.GlobalLossyDrops,
			WatchdogDrops: e.GlobalWatchdogDrops, LosslessDrops: e.GlobalLosslessDrops,
			TotalPauseTicks: pauseTicks, MaxPauseHold: maxHold, IsolatedPorts: isolated,
			WatchdogDetections: wd, DeadlockDetections: dl,
			InnocentByteTicks: e.InnocentTotal(),
			ThroughputGbps:    float64(e.GlobalRxBytes*8) / elapsedSec / 1e9,
		})
	}
	writeJSON(w, rows)
}
