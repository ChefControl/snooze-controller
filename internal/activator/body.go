package activator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	maxSpool = 8 << 20  // how much of one request's body is kept in memory while its caller is held
	allSpool = 32 << 20 // and of all of them together
	passing  = 64 << 10 // how much once it goes to the pod
)

var errEndedEarly = errors.New("the request ended early")

// patient is the body of a request. A caller that has said how much it will send, and then sends nothing
// for the whole limit, is gone. Without a limit it may take its time: a stream can be silent for long.
type patient struct {
	io.ReadCloser
	conn  *http.ResponseController
	limit time.Duration // zero: none

	mu     sync.Mutex // held while reading
	closed bool
}

func (p *patient) Read(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return 0, http.ErrBodyReadAfterClose
	}
	if p.limit > 0 {
		p.conn.SetReadDeadline(time.Now().Add(p.limit))
		defer p.conn.SetReadDeadline(time.Time{})
	}
	return p.ReadCloser.Read(b)
}

// Close also ends a read that is waiting for the caller. The connection must not be touched any more
// once the request has been handled.
//
// Closing reads what is left of a short body, so that the connection can be used again. That gets a
// moment, but no more: the answer goes out only after it.
func (p *patient) Close() error {
	until := time.Now().Add(time.Second)
	if !p.mu.TryLock() {
		until = time.Unix(1, 0)
		if p.conn.SetReadDeadline(until) != nil {
			return p.ReadCloser.Close()
		}
		p.mu.Lock()
	}
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	p.conn.SetReadDeadline(until)
	defer p.conn.SetReadDeadline(time.Time{})
	return p.ReadCloser.Close()
}

// spool reads a request's body while its caller is held. The HTTP/1 server notices that a caller left
// only once it has read the whole body. Without this, a request that was given up during a wake would
// still be delivered, and so perhaps several times.
type spool struct {
	a    *Activator
	body io.ReadCloser
	fail context.CancelCauseFunc // ends the hold
	done chan struct{}           // nothing reads the body any more

	mu     sync.Mutex
	more   *sync.Cond
	buf    []byte
	err    error // how the body ended
	passed bool  // the hold is over
	closed bool
}

func (a *Activator) spool(body io.ReadCloser, fail context.CancelCauseFunc) *spool {
	p := &spool{a: a, body: body, fail: fail, done: make(chan struct{})}
	p.more = sync.NewCond(&p.mu)
	go p.fill()
	return p
}

func (p *spool) fill() {
	defer close(p.done)
	chunk := buffers.Get().(*[]byte)
	defer buffers.Put(chunk)
	for {
		p.mu.Lock()
		for !p.closed && p.full() {
			p.more.Wait()
		}
		closed := p.closed
		p.mu.Unlock()
		if closed {
			return
		}
		n, err := p.body.Read(*chunk)
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return
		}
		p.buf, p.err = append(p.buf, (*chunk)[:n]...), err
		p.a.spooled.Add(int64(n))
		if err != nil && err != io.EOF && !p.passed {
			p.fail(fmt.Errorf("%w: %v", errEndedEarly, err))
		}
		p.more.Broadcast()
		p.mu.Unlock()
		if err != nil {
			return
		}
	}
}

func (p *spool) full() bool {
	if p.passed {
		return len(p.buf) >= passing
	}
	return len(p.buf) >= maxSpool || p.a.spooled.Load() >= allSpool
}

// pass says that the hold is over. From now on the body is passed on as it is read.
func (p *spool) pass() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.passed = true
	p.more.Broadcast()
}

func (p *spool) Read(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for len(p.buf) == 0 && p.err == nil && !p.closed {
		p.more.Wait()
	}
	switch {
	case p.closed:
		return 0, http.ErrBodyReadAfterClose
	case len(p.buf) == 0:
		return 0, p.err
	}
	n := copy(b, p.buf)
	if p.buf = p.buf[n:]; len(p.buf) == 0 {
		p.buf = nil // a large one isn't needed any more
	}
	p.a.spooled.Add(int64(-n))
	p.more.Broadcast()
	return n, nil
}

func (p *spool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		<-p.done
		return nil
	}
	p.closed = true
	p.a.spooled.Add(int64(-len(p.buf)))
	p.buf = nil
	p.more.Broadcast()
	p.mu.Unlock()
	err := p.body.Close()
	<-p.done
	return err
}
