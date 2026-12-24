// Package vex provides a thin Go client that auto-spawns vexd or connects to VEX_URL + http.RoundTripper.
package vex

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type Gate struct {
	Endpoint, RootID string
	Epoch            uint64
	Client           *http.Client
	cmd              *exec.Cmd
	seq              atomic.Uint64
}

func Start(endpoint, rootID, binPath string, epoch uint64) (*Gate, error) {
	if endpoint == "" {
		if env := os.Getenv("VEX_URL"); env != "" { endpoint = env } else { endpoint = "http://127.0.0.1:4100" }
	}
	endpoint = strings.TrimRight(endpoint, "/")
	client := http.DefaultClient
	baseURL := endpoint
	if strings.HasPrefix(endpoint, "unix://") {
		sockPath := strings.TrimPrefix(endpoint, "unix://")
		baseURL = "http://unix"
		client = &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "unix", sockPath)
				},
			},
		}
	}
	g := &Gate{Endpoint: baseURL, RootID: rootID, Epoch: epoch, Client: client}
	if os.Getenv("VEX_URL") == "" && !strings.HasPrefix(endpoint, "unix://") {
		if _, err := g.Client.Get(g.Endpoint + "/_vex/health"); err != nil {
			g.cmd = exec.Command(binPath)
			g.cmd.Env = append(os.Environ(), "VEX_LISTEN="+strings.TrimPrefix(g.Endpoint, "http://"))
			if err := g.cmd.Start(); err != nil { return nil, err }
			for i := 0; i < 30; i++ {
				if r, err := g.Client.Get(g.Endpoint + "/_vex/health"); err == nil && r.StatusCode == 200 { _ = r.Body.Close(); break }
				time.Sleep(50 * time.Millisecond)
			}
		}
	}
	return g, nil
}

func (g *Gate) Call(method, path, trigger, resource, action string, maxCost uint64, body []byte) (*http.Response, error) {
	req, err := http.NewRequest(method, g.Endpoint+path, bytes.NewReader(body))
	if err != nil { return nil, err }
	for k, v := range map[string]string{
		"X-VEX-Trigger": trigger, "X-VEX-Resource": resource, "X-VEX-Action": action,
		"X-VEX-Epoch": strconv.FormatUint(g.Epoch, 10), "X-VEX-MaxCost": strconv.FormatUint(maxCost, 10), "X-VEX-RootId": g.RootID,
	} { req.Header.Set(k, v) }
	if g.Client != nil {
		return g.Client.Do(req)
	}
	return http.DefaultClient.Do(req)
}

// RoundTrip implements http.RoundTripper as a 1-line drop-in transport for any Go HTTP/OpenAI client.
func (g *Gate) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	if clone.Header.Get("X-VEX-Trigger") == "" {
		clone.Header.Set("X-VEX-Trigger", "rt_"+strconv.FormatUint(g.seq.Add(1), 10))
	}
	if clone.Header.Get("X-VEX-Epoch") == "" { clone.Header.Set("X-VEX-Epoch", strconv.FormatUint(g.Epoch, 10)) }
	if clone.Header.Get("X-VEX-RootId") == "" { clone.Header.Set("X-VEX-RootId", g.RootID) }
	return http.DefaultTransport.RoundTrip(clone)
}

func (g *Gate) Close() { if g.cmd != nil && g.cmd.Process != nil { _ = g.cmd.Process.Kill(); _, _ = g.cmd.Process.Wait() } }
