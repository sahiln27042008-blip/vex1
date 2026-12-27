package vexd

import (
	"encoding/json"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Reconciler is an opt-in background worker that polls configured read-only status URLs
// to drain UNKNOWN entries into Committed or Aborted without manual intervention.
type Reconciler struct {
	engine    *Engine
	endpoints []string
	client    *http.Client
	logger    *AsyncLogger
	interval  time.Duration
	stopCh    chan struct{}
	once      sync.Once
}

func NewReconciler(engine *Engine, endpoints []string, interval time.Duration, logger *AsyncLogger) *Reconciler {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	return &Reconciler{
		engine:    engine,
		endpoints: endpoints,
		client:    &http.Client{Timeout: 3 * time.Second},
		logger:    logger,
		interval:  interval,
		stopCh:    make(chan struct{}),
	}
}

func (r *Reconciler) Start() {
	if r == nil || len(r.endpoints) == 0 {
		return
	}
	go r.loop()
}

func (r *Reconciler) Close() {
	if r == nil {
		return
	}
	r.once.Do(func() {
		close(r.stopCh)
	})
}

func (r *Reconciler) ReconcileOnce() int {
	if r == nil || len(r.endpoints) == 0 {
		return 0
	}
	entries := r.engine.UnknownEntries()
	drained := 0
	for _, u := range entries {
		for _, tmpl := range r.endpoints {
			urlStr := strings.ReplaceAll(tmpl, "{intent_key}", u.IntentKey)
			urlStr = strings.ReplaceAll(urlStr, "{trigger}", u.Trigger)
			resp, err := r.client.Get(urlStr)
			if err != nil {
				continue
			}
			var res struct {
				Outcome    string `json:"outcome"`
				ActualCost uint64 `json:"actual_cost"`
				Proof      string `json:"proof"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&res)
			_ = resp.Body.Close()

			if resp.StatusCode == http.StatusOK && (res.Outcome == "committed" || res.Outcome == "aborted") {
				proof := res.Proof
				if proof == "" {
					proof = "reconciler:" + urlStr
				}
				if err := r.engine.Reconcile(u.IntentKey, res.Outcome, res.ActualCost, proof); err == nil {
					drained++
					break
				}
			}
		}
	}
	return drained
}

func (r *Reconciler) loop() {
	for {
		jitter := time.Duration(rand.Int63n(int64(r.interval/2) + 1))
		timer := time.NewTimer(r.interval + jitter)
		select {
		case <-r.stopCh:
			timer.Stop()
			return
		case <-timer.C:
			if n := r.ReconcileOnce(); n > 0 && r.logger != nil {
				r.logger.Logf("reconciler drained %d UNKNOWN entries", n)
			}
		}
	}
}
