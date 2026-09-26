package s3

import (
	"crypto/tls"
	"net/http/httptrace"
	"testing"
	"time"
)

// A phase breakdown is only useful if it partitions the round trip: no phase
// negative, and no phase longer than the whole. The ordering of net/http's
// trace callbacks does not guarantee that on its own, so it is asserted here
// with the callbacks driven by hand rather than by a race with a real server.

// fire replays a trace's callbacks in a given order, with the tracer's clock
// fields set directly so the test does not depend on how fast it runs.
func drive(t *testing.T, wroteOffset, firstByteOffset, doneOffset time.Duration) Phases {
	t.Helper()
	tr := newTracer()
	base := tr.start
	hooks := tr.trace()
	hooks.GotConn(httptrace.GotConnInfo{Reused: true})

	tr.mu.Lock()
	tr.gotConn = base
	tr.wroteAt = base.Add(wroteOffset)
	tr.firstByte = base.Add(firstByteOffset)
	tr.mu.Unlock()

	tr.headersDone()
	// done() measures body time against the wall clock, so wind the start
	// of the body back to where the caller wants "now" to fall.
	tr.mu.Lock()
	shift := time.Since(base) - doneOffset
	tr.start = tr.start.Add(shift)
	tr.bodyFrom = tr.bodyFrom.Add(shift)
	tr.mu.Unlock()
	return tr.done()
}

func TestPhasesPartitionTheRoundTrip(t *testing.T) {
	cases := []struct {
		name                        string
		wrote, firstByte, done      time.Duration
		wantTTFBZero, wantWriteZero bool
	}{
		{name: "response after the write", wrote: 10 * time.Millisecond,
			firstByte: 30 * time.Millisecond, done: 50 * time.Millisecond},
		{name: "response during the write", wrote: 30 * time.Millisecond,
			firstByte: 10 * time.Millisecond, done: 50 * time.Millisecond,
			wantTTFBZero: true},
		{name: "response exactly at the write", wrote: 20 * time.Millisecond,
			firstByte: 20 * time.Millisecond, done: 40 * time.Millisecond,
			wantTTFBZero: true},
		{name: "nothing after the first byte", wrote: 10 * time.Millisecond,
			firstByte: 20 * time.Millisecond, done: 20 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := drive(t, tc.wrote, tc.firstByte, tc.done)
			for name, v := range map[string]int64{
				"write": p.WriteNs, "ttfb": p.TTFBNs, "body": p.BodyNs, "total": p.TotalNs,
			} {
				if v < 0 {
					t.Errorf("%s is negative (%d); a phase cannot run backwards", name, v)
				}
			}
			if sum := p.WriteNs + p.TTFBNs + p.BodyNs; sum > p.TotalNs+int64(2*time.Millisecond) {
				t.Errorf("phases sum to %d but the round trip took %d", sum, p.TotalNs)
			}
			if tc.wantTTFBZero && p.TTFBNs != 0 {
				t.Errorf("the answer began before the request was sent, so there was no wait to report; got %d", p.TTFBNs)
			}
			if !tc.wantTTFBZero && p.TTFBNs <= 0 {
				t.Errorf("there was a measurable wait and it was reported as %d", p.TTFBNs)
			}
		})
	}
}

// Reuse is the headline diagnostic, so the flags behind it are checked
// rather than assumed.
func TestGotConnRecordsReuse(t *testing.T) {
	for _, reused := range []bool{true, false} {
		tr := newTracer()
		tr.trace().GotConn(httptrace.GotConnInfo{
			Reused: reused, WasIdle: reused, IdleTime: 5 * time.Millisecond,
		})
		p := tr.done()
		if p.Reused != reused {
			t.Errorf("Reused=%v, want %v", p.Reused, reused)
		}
		if reused && p.NewConns != 0 {
			t.Errorf("a reused connection counted %d new connections", p.NewConns)
		}
		if !reused && p.NewConns != 1 {
			t.Errorf("a fresh connection counted %d new connections, want 1", p.NewConns)
		}
	}
}

// A handshake that failed is not a handshake that took time.
func TestFailedHandshakesAreNotTimed(t *testing.T) {
	tr := newTracer()
	h := tr.trace()
	h.TLSHandshakeStart()
	time.Sleep(time.Millisecond)
	h.TLSHandshakeDone(tls.ConnectionState{}, errTLS{})
	if p := tr.done(); p.TLSNs != 0 {
		t.Errorf("a failed handshake was timed as %d ns", p.TLSNs)
	}
	if tr.tlsInfo() != nil {
		t.Error("a failed handshake reported connection state")
	}
}

type errTLS struct{}

func (errTLS) Error() string { return "handshake failed" }
