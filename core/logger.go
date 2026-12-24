package vexd

import (
	"fmt"
	"io"
	"os"
	"sync/atomic"
)

// AsyncLogger is a bounded, non-blocking ring-buffered logger.
// It drops non-critical entries when full and never blocks request goroutines.
type AsyncLogger struct {
	ch      chan string
	dropped atomic.Int64
	stopCh  chan struct{}
	closed  atomic.Bool
	out     io.Writer
}

func NewAsyncLogger(bufSize int, out io.Writer) *AsyncLogger {
	if bufSize <= 0 {
		bufSize = 1024
	}
	if out == nil {
		out = os.Stderr
	}
	al := &AsyncLogger{
		ch:     make(chan string, bufSize),
		stopCh: make(chan struct{}),
		out:    out,
	}
	go al.drainLoop()
	return al
}

func (al *AsyncLogger) Logf(format string, args ...any) {
	if al == nil || al.closed.Load() {
		return
	}
	msg := fmt.Sprintf(format, args...)
	select {
	case al.ch <- msg:
	default:
		al.dropped.Add(1)
	}
}

func (al *AsyncLogger) Dropped() int64 {
	if al == nil {
		return 0
	}
	return al.dropped.Load()
}

func (al *AsyncLogger) drainLoop() {
	for {
		select {
		case msg := <-al.ch:
			_, _ = fmt.Fprintln(al.out, msg)
		case <-al.stopCh:
			for {
				select {
				case msg := <-al.ch:
					_, _ = fmt.Fprintln(al.out, msg)
				default:
					return
				}
			}
		}
	}
}

func (al *AsyncLogger) Close() {
	if al == nil {
		return
	}
	if al.closed.CompareAndSwap(false, true) {
		close(al.stopCh)
	}
}
