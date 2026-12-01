package sim

// accumulate is phase 7: per-tick counters, pause durations and
// innocent-traffic attribution.
func (e *Engine) accumulate(t int64) {
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			for pri := 0; pri < NumPri; pri++ {
				q := p.Ingress[pri]
				if q.Paused {
					q.PauseHold++
					q.PauseTicks++
					if q.PauseHold > q.MaxHoldTicks {
						q.MaxHoldTicks = q.PauseHold
					}
				}
				if q.Bytes > q.MaxBytes {
					q.MaxBytes = q.Bytes
				}
			}
		}
	}
	e.accountInnocent(t)
}

// accountInnocent charges queue-time to flows and, when a frame is blocked
// by a pause chain whose root is NOT that frame's own destination, counts
// it as innocent collateral (requirement #6).
func (e *Engine) accountInnocent(t int64) {
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			if p.PeerDev < 0 {
				continue
			}
			for pri := P2; pri < NumPri; pri++ {
				q := p.Ingress[pri]
				if q.Bytes == 0 {
					continue
				}
				blocked := e.egressPaused(p, pri) || q.Paused
				if !blocked {
					continue
				}
				root := q.PauseOrigin
				if root < 0 {
					// egress-side block: pull the root from the neighbor
					if r := e.neighborPauseRoot(p, pri); r >= 0 {
						root = r
					}
				}
				// charge each queued frame's flow
				for _, pkt := range q.Frames {
					fm := e.FlowStat[pkt.Flow]
					fm.BlockedByteTicks += int64(pkt.Bytes)
					if q.Bytes > fm.MaxQueuedBytes {
						fm.MaxQueuedBytes = q.Bytes
					}
					if root >= 0 {
						fm.RootCauses[root] += int64(pkt.Bytes)
					}
					if root >= 0 && root != fm.Spec.Dst {
						fm.InnocentBlockTicks++
						fm.InnocentByteTicks += int64(pkt.Bytes)
						e.innocentBytes += int64(pkt.Bytes)
					}
				}
			}
		}
	}
}

// neighborPauseRoot walks one hop to the connected neighbor queue and
// returns its pause-chain origin device.
func (e *Engine) neighborPauseRoot(p *Port, pri int) int {
	ln := p.Link
	var dst PortRef
	if ln.A.Dev == p.Device.ID && ln.A.Port == p.ID {
		dst = ln.B
	} else {
		dst = ln.A
	}
	return e.Devices[dst.Dev].Ports[dst.Port].Ingress[pri].PauseOrigin
}

// sample records one point of the global time series.
func (e *Engine) sample(t int64) {
	s := Sample{
		Tick:          t,
		RxBytes:       e.GlobalRxBytes,
		TxBytes:       e.GlobalTxBytes,
		LossyDrops:    e.GlobalLossyDrops,
		LosslessDrops: e.GlobalLosslessDrops,
		InnocentBT:    e.innocentBytes,
	}
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			if p.Isolated {
				s.IsolatedPorts++
			}
			for _, q := range p.Ingress {
				s.TotalQueueBytes += q.Bytes
				if q.Paused {
					s.PausedQueues++
				}
				if q.Blocked {
					s.BlockedQueues++
				}
			}
		}
	}
	e.Samples = append(e.Samples, s)
}
