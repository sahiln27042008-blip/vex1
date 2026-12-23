package vexd

import (
	"sync"
	"time"
)

type Cytokine struct {
	RootID    string    `json:"root_id"`
	Reason    string    `json:"reason"`
	Timestamp time.Time `json:"timestamp"`
}

// ApoptosisEngine manages dual-mode (hard vs. bypass) apoptosis and liveness heartbeats.
type ApoptosisEngine struct {
	mu         sync.Mutex
	engine     *Engine
	ttl        time.Duration
	heartbeats map[string]time.Time
	cytokines  []Cytokine
	stopCh     chan struct{}
}

func NewApoptosisEngine(engine *Engine, ttl time.Duration) *ApoptosisEngine {
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	ae := &ApoptosisEngine{
		engine:     engine,
		ttl:        ttl,
		heartbeats: make(map[string]time.Time),
		stopCh:     make(chan struct{}),
	}
	go ae.reapLoop()
	return ae
}

func (ae *ApoptosisEngine) Close() {
	select {
	case <-ae.stopCh:
	default:
		close(ae.stopCh)
	}
}

func (ae *ApoptosisEngine) Heartbeat(rootID string) {
	if rootID == "" {
		return
	}
	ae.mu.Lock()
	ae.heartbeats[rootID] = time.Now()
	ae.mu.Unlock()
}

func (ae *ApoptosisEngine) EmitCytokine(rootID, reason string) {
	ae.mu.Lock()
	ae.cytokines = append(ae.cytokines, Cytokine{
		RootID:    rootID,
		Reason:    reason,
		Timestamp: time.Now(),
	})
	if len(ae.cytokines) > 256 {
		ae.cytokines = ae.cytokines[len(ae.cytokines)-256:]
	}
	delete(ae.heartbeats, rootID)
	ae.mu.Unlock()
}

func (ae *ApoptosisEngine) Cytokines() []Cytokine {
	ae.mu.Lock()
	defer ae.mu.Unlock()
	out := make([]Cytokine, len(ae.cytokines))
	copy(out, ae.cytokines)
	return out
}

func (ae *ApoptosisEngine) reapLoop() {
	interval := ae.ttl / 4
	if interval < 20*time.Millisecond {
		interval = 20 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ae.stopCh:
			return
		case now := <-ticker.C:
			var expired []string
			ae.mu.Lock()
			for rootID, last := range ae.heartbeats {
				if now.Sub(last) > ae.ttl {
					expired = append(expired, rootID)
				}
			}
			for _, id := range expired {
				delete(ae.heartbeats, id)
			}
			ae.mu.Unlock()

			for _, id := range expired {
				_ = ae.engine.RootAbort(id)
				ae.EmitCytokine(id, "heartbeat_ttl_expired")
			}
		}
	}
}
