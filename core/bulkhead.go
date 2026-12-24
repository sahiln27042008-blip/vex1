package vexd

import (
	"net"
	"net/http"
	"sync"
	"time"
)

// HostBulkheads isolates HTTP connection pools per upstream scheme://host so a hung host
// cannot exhaust sockets or ephemeral ports for healthy hosts.
type HostBulkheads struct {
	mu      sync.RWMutex
	clients map[string]*http.Client
	maxIdle int
}

func NewHostBulkheads(maxIdlePerHost int) *HostBulkheads {
	if maxIdlePerHost <= 0 {
		maxIdlePerHost = 128
	}
	return &HostBulkheads{
		clients: make(map[string]*http.Client),
		maxIdle: maxIdlePerHost,
	}
}

func (hb *HostBulkheads) ClientFor(hostKey string) *http.Client {
	hb.mu.RLock()
	c, ok := hb.clients[hostKey]
	hb.mu.RUnlock()
	if ok {
		return c
	}

	hb.mu.Lock()
	defer hb.mu.Unlock()
	if c, ok := hb.clients[hostKey]; ok {
		return c
	}

	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     false,
		MaxIdleConns:          hb.maxIdle * 2,
		MaxIdleConnsPerHost:   hb.maxIdle,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	c = &http.Client{Transport: tr}
	hb.clients[hostKey] = c
	return c
}

func (hb *HostBulkheads) HostCount() int {
	hb.mu.RLock()
	defer hb.mu.RUnlock()
	return len(hb.clients)
}
