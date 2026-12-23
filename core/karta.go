package vexd

import (
	"sync"
	"time"
)

type actorState struct {
	score       float64
	lastUpdate  time.Time
	quarantined bool
}

// KartaQuarantine implements leaky-bucket hysteresis actor quarantine.
// Transient blips never evict healthy actors; repeated faults quarantine until score < releaseThreshold.
type KartaQuarantine struct {
	mu                  sync.Mutex
	actors              map[string]*actorState
	quarantineThreshold float64
	releaseThreshold    float64
	decayPerSec         float64
}

func NewKartaQuarantine(quarantineThresh, releaseThresh, decayPerSec float64) *KartaQuarantine {
	if quarantineThresh <= 0 {
		quarantineThresh = 3.0
	}
	if releaseThresh <= 0 {
		releaseThresh = 1.0
	}
	if decayPerSec <= 0 {
		decayPerSec = 0.5
	}
	return &KartaQuarantine{
		actors:              make(map[string]*actorState),
		quarantineThreshold: quarantineThresh,
		releaseThreshold:    releaseThresh,
		decayPerSec:         decayPerSec,
	}
}

func (kq *KartaQuarantine) decayLocked(st *actorState, now time.Time) {
	elapsed := now.Sub(st.lastUpdate).Seconds()
	if elapsed > 0 {
		st.score -= elapsed * kq.decayPerSec
		if st.score < 0 {
			st.score = 0
		}
		st.lastUpdate = now
	}
	if st.quarantined && st.score < kq.releaseThreshold {
		st.quarantined = false
	}
}

func (kq *KartaQuarantine) Allow(actorID string) bool {
	if actorID == "" {
		return true
	}
	now := time.Now()
	kq.mu.Lock()
	defer kq.mu.Unlock()
	st, ok := kq.actors[actorID]
	if !ok {
		return true
	}
	kq.decayLocked(st, now)
	return !st.quarantined
}

func (kq *KartaQuarantine) RecordFault(actorID string, weight float64) bool {
	if actorID == "" {
		return false
	}
	now := time.Now()
	kq.mu.Lock()
	defer kq.mu.Unlock()
	st, ok := kq.actors[actorID]
	if !ok {
		st = &actorState{lastUpdate: now}
		kq.actors[actorID] = st
	}
	kq.decayLocked(st, now)
	st.score += weight
	if st.score >= kq.quarantineThreshold {
		st.quarantined = true
	}
	return st.quarantined
}

func (kq *KartaQuarantine) Score(actorID string) (float64, bool) {
	now := time.Now()
	kq.mu.Lock()
	defer kq.mu.Unlock()
	st, ok := kq.actors[actorID]
	if !ok {
		return 0, false
	}
	kq.decayLocked(st, now)
	return st.score, st.quarantined
}
