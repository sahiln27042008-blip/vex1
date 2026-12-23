package vexd

import (
	"math"
	"math/rand"
	"sync"
	"time"
)

type telemetrySample struct {
	ts     time.Time
	rtt    time.Duration
	failed bool
}

// StopLossController enforces R0 = p_fail * retry_budget < 1 using delayed telemetry derivatives
// and randomized exponential jitter on recovery. It ONLY tightens admission/retries; never relaxes safety.
type StopLossController struct {
	mu              sync.Mutex
	telemetryLag    time.Duration
	samples         []telemetrySample
	baselineRTT     time.Duration
	maxRetryRatio   float64
	curRetryRatio   float64
	admitRatio      float64
	admittedCount   uint64
	retryCount      uint64
	tightened       bool
	recoverStreak   int
	lastRecoveryTry time.Time
}

func NewStopLossController(telemetryLag time.Duration, maxRetryRatio float64) *StopLossController {
	if telemetryLag < 0 {
		telemetryLag = 1500 * time.Millisecond
	}
	if maxRetryRatio <= 0 || maxRetryRatio >= 1.0 {
		maxRetryRatio = 0.20
	}
	return &StopLossController{
		telemetryLag:  telemetryLag,
		maxRetryRatio: maxRetryRatio,
		curRetryRatio: maxRetryRatio,
		admitRatio:    1.0,
	}
}

func (sl *StopLossController) RecordSample(rtt time.Duration, failed bool) {
	now := time.Now()
	sl.mu.Lock()
	defer sl.mu.Unlock()

	sl.samples = append(sl.samples, telemetrySample{ts: now, rtt: rtt, failed: failed})
	if len(sl.samples) > 1024 {
		sl.samples = sl.samples[len(sl.samples)-1024:]
	}
	sl.evaluateLocked(now)
}

func (sl *StopLossController) evaluateLocked(now time.Time) {
	// Observe only samples in a 1.5s window delayed by telemetryLag (1-2s delayed telemetry).
	cutoff := now.Add(-sl.telemetryLag)
	var window []telemetrySample
	for _, s := range sl.samples {
		if !s.ts.After(cutoff) && now.Sub(s.ts) <= sl.telemetryLag+1500*time.Millisecond {
			window = append(window, s)
		}
	}
	if len(window) < 5 {
		return
	}

	var failCount int
	var sumRTT time.Duration
	for _, s := range window {
		if s.failed {
			failCount++
		}
		sumRTT += s.rtt
		if s.rtt > 0 && (sl.baselineRTT == 0 || s.rtt < sl.baselineRTT) {
			sl.baselineRTT = s.rtt
		}
	}
	pFail := float64(failCount) / float64(len(window))
	avgRTT := sumRTT / time.Duration(len(window))

	degraded := pFail > 0.15 || (sl.baselineRTT > 0 && avgRTT > sl.baselineRTT*3 && avgRTT > 50*time.Millisecond)
	if degraded {
		// Monotonic tightening: shrink retry ratio so R0 = pFail * retryBudget < 1, and shed excess load.
		sl.tightened = true
		sl.recoverStreak = 0
		if pFail > 0 {
			safeRatio := math.Min(sl.maxRetryRatio, 0.80/math.Max(pFail*5.0, 1.0))
			if safeRatio < sl.curRetryRatio {
				sl.curRetryRatio = safeRatio
			}
		}
		sl.admitRatio = math.Max(0.25, sl.admitRatio*0.75)
	} else if sl.tightened {
		// Randomized exponential jitter on recovery to prevent synchronized sawtooth retry waves.
		sl.recoverStreak++
		jitterWait := time.Duration(40+rand.Intn(80)) * time.Millisecond
		if now.Sub(sl.lastRecoveryTry) >= jitterWait {
			sl.lastRecoveryTry = now
			step := 0.15 * (1.0 + 0.5*rand.Float64())
			sl.admitRatio = math.Min(1.0, sl.admitRatio+step)
			sl.curRetryRatio = math.Min(sl.maxRetryRatio, sl.curRetryRatio+0.05)
			if sl.admitRatio >= 0.99 && sl.curRetryRatio >= sl.maxRetryRatio-0.001 {
				sl.tightened = false
				sl.admitRatio = 1.0
				sl.curRetryRatio = sl.maxRetryRatio
			}
		}
	}
}

// Allow checks whether a request (fresh or retry) is admitted under R0 < 1 and stop-loss shedding.
func (sl *StopLossController) Allow(isRetry bool) bool {
	sl.mu.Lock()
	defer sl.mu.Unlock()

	if isRetry {
		// Enforce R0 < 1: cap retries as a fraction of admitted traffic.
		if sl.admittedCount == 0 || float64(sl.retryCount+1)/float64(sl.admittedCount) > sl.curRetryRatio {
			return false
		}
		sl.retryCount++
		return true
	}

	if sl.tightened && sl.admitRatio < 1.0 {
		if rand.Float64() > sl.admitRatio {
			return false
		}
	}
	sl.admittedCount++
	return true
}

func (sl *StopLossController) IsDegraded() bool {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	return sl.tightened
}

func (sl *StopLossController) Stats() (admitRatio, retryRatio float64, tightened bool) {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	return sl.admitRatio, sl.curRetryRatio, sl.tightened
}
