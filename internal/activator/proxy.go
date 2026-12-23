package activator

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

// portKind is what a service's port says about itself, through its appProtocol or its name.
type portKind int

const (
	unknown portKind = iota // listen to what the caller says first
	web                     // HTTP: wait for a request, however long that takes
	raw                     // anything else, encrypted traffic included
)

func kindOf(name, appProtocol string) portKind {
	if appProtocol != "" {
		switch strings.ToLower(strings.TrimPrefix(appProtocol, "kubernetes.io/")) {
		case "http", "http2", "h2c", "ws", "grpc":
			return web
		}
		return raw
	}
	name = strings.ToLower(name)
	is := func(s string) bool { return name == s || strings.HasPrefix(name, s+"-") }
	switch {
	case is("http"), is("http2"), is("h2c"), is("ws"), is("grpc"), is("web"):
		return web
	case is("https"), is("tls"), is("wss"), is("tcp"):
		return raw
	}
	return unknown
}

// listener accepts the traffic for one port of one service. Web requests go to an HTTP server, so each
// can be counted; everything else is copied byte by byte.
type listener struct {
	svc    *service
	port   string
	kind   portKind
	ln     net.Listener
	web    chan net.Conn
	ctx    context.Context
	cancel context.CancelCauseFunc
	server *http.Server
	closed chan struct{} // every web request has had its answer
}

var errStops = errors.New("the activator no longer serves this")

func serve(ln net.Listener, svc *service, port string, kind portKind) *listener {
	l := &listener{svc: svc, port: port, kind: kind, ln: ln, web: make(chan net.Conn), closed: make(chan struct{})}
	l.ctx, l.cancel = context.WithCancelCause(context.Background())
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	l.server = &http.Server{Handler: http.HandlerFunc(l.serveWeb), Protocols: &protocols, ReadHeaderTimeout: time.Minute,
		IdleTimeout: 10 * time.Minute, BaseContext: func(net.Listener) context.Context { return l.ctx },
		ConnContext: func(ctx context.Context, _ net.Conn) context.Context { return context.WithValue(ctx, pinKey{}, &pin{}) }, ErrorLog: log.New(io.Discard, "", 0)}
	go l.server.Serve(webListener{l})
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				if l.ctx.Err() != nil {
					return
				}
				time.Sleep(50 * time.Millisecond) // out of file descriptors, for instance
				continue
			}
			go l.handle(conn)
		}
	}()
	return l
}

// pin remembers which pod a caller's connection went to. Its later requests go there too, as they would
// without the activator.
type (
	pin    struct{ atomic.Pointer[types.UID] }
	pinKey struct{}
)

func (l *listener) close() {
	l.cancel(errStops)
	l.ln.Close()
	go func() {
		defer close(l.closed)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		l.server.Shutdown(ctx)
		l.server.Close()
	}()
}

// webListener hands the connections that carry web requests to the HTTP server.
type webListener struct{ l *listener }

func (w webListener) Accept() (net.Conn, error) {
	select {
	case c := <-w.l.web:
		return c, nil
	case <-w.l.ctx.Done():
		return nil, net.ErrClosed
	}
}
func (w webListener) Close() error   { return nil }
func (w webListener) Addr() net.Addr { return w.l.ln.Addr() }

func (l *listener) handle(conn net.Conn) {
	plain := conn // conn changes below
	stop := context.AfterFunc(l.ctx, func() { plain.Close() })
	if l.kind != raw {
		c := &peeked{Conn: conn, r: bufio.NewReaderSize(conn, 16<<10)}
		isWeb, err := l.sniff(c)
		if err != nil {
			stop()
			conn.Close() // it left without a word, so nothing was needed
			return
		}
		conn = c
		if isWeb {
			stop() // the HTTP server closes it
			select {
			case l.web <- conn:
			case <-l.ctx.Done():
				conn.Close()
			}
			return
		}
	}
	defer stop()
	l.serveRaw(conn)
}

// peeked is a connection whose first bytes have been looked at.
type peeked struct {
	net.Conn
	r *bufio.Reader
}

func (p *peeked) Read(b []byte) (int, error) { return p.r.Read(b) }

var methods = []string{"GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH", "PRI",
	"PROPFIND", "PROPPATCH", "MKCOL", "COPY", "MOVE", "LOCK", "UNLOCK", "REPORT", "SEARCH", "MKCALENDAR", "QUERY"}

// sniff decides from the first line whether the caller speaks HTTP. In many other protocols the server
// speaks first, so on a port that doesn't say what it carries, a caller that stays silent for a moment
// is not taken for a web client.
func (l *listener) sniff(c *peeked) (isWeb bool, err error) {
	wait := l.svc.a.cfg.Sniff
	rest := 5 * wait // for the rest of a line that has begun
	if l.kind == web {
		wait = 10 * time.Minute // a browser may open a connection long before it uses it
		rest = time.Minute
	}
	c.SetReadDeadline(time.Now().Add(wait))
	defer c.SetReadDeadline(time.Time{})
	for n := 1; ; n = c.r.Buffered() + 1 {
		if n > c.r.Size() {
			return true, nil // a very long address, after a known method
		}
		_, err := c.r.Peek(n)
		line, _ := c.r.Peek(c.r.Buffered())
		if i := bytes.IndexByte(line, '\n'); i >= 0 {
			line = bytes.TrimRight(line[:i], "\r")
			return couldBeWeb(line) && bytes.Contains(line, []byte(" HTTP/")), nil
		}
		if len(line) > 0 && !couldBeWeb(line) {
			return false, nil
		}
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				if l.kind == web && len(line) == 0 {
					return false, err
				}
				return false, nil
			}
			if len(line) > 0 {
				return false, nil // it said something and closed its side
			}
			return false, err
		}
		c.SetReadDeadline(time.Now().Add(rest))
	}
}

// couldBeWeb: the line so far is, or is the beginning of, a request with a known method.
func couldBeWeb(line []byte) bool {
	word, _, full := bytes.Cut(line, []byte(" "))
	return slices.ContainsFunc(methods, func(m string) bool {
		return full && string(word) == m || !full && strings.HasPrefix(m, string(word))
	})
}

func (l *listener) hold(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, l.svc.a.cfg.Hold, errors.New("the machine didn't wake up in time"))
}

func (l *listener) serveWeb(w http.ResponseWriter, r *http.Request) {
	s := l.svc
	if s.ignored(r.URL.Path) {
		to, ok := s.awakeBackend(l.port)
		if !ok {
			http.Error(w, "asleep", http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithCancelCause(r.Context())
		defer cancel(nil)
		f := s.a.track(&flow{svc: s, to: to, cancel: cancel, ignored: true})
		defer s.a.untrack(f)
		forward(w, r.WithContext(ctx), to.addr(l.port))
		return
	}
	end := s.begin()
	defer end()
	early, fail := context.WithCancelCause(r.Context())
	defer fail(nil)
	if r.ContentLength != 0 {
		body := &patient{ReadCloser: r.Body, conn: http.NewResponseController(w)}
		if r.ContentLength > 0 {
			body.limit = s.a.cfg.Hold + time.Second // a hold that takes as long ends first, with a 503
		}
		r.Body = body
		defer body.Close()
	}
	var held *spool
	if r.ContentLength != 0 && r.ProtoMajor == 1 && !s.isOpen(l.port) {
		held = s.a.spool(r.Body, fail)
		r.Body = held
		defer held.Close()
	}
	my, _ := r.Context().Value(pinKey{}).(*pin)
	prefer := types.UID("")
	if my != nil && my.Load() != nil {
		prefer = *my.Load()
	}
	hctx, done := l.hold(early)
	to, err := s.acquire(hctx, l.port, prefer)
	done()
	if err != nil {
		if r.Context().Err() == nil {
			log.Printf("service %s: closed a held request: %v", s.key(), err)
		}
		// Always an answer: without one, the HTTP server would say 200, and a caller that only closed
		// its sending side would believe it.
		w.Header().Set("Connection", "close")
		code := http.StatusServiceUnavailable
		if errors.Is(err, errEndedEarly) {
			code = http.StatusBadRequest
		}
		http.Error(w, err.Error(), code)
		return
	}
	if my != nil {
		my.Store(&to.pod.UID)
	}
	if held != nil {
		held.pass()
	}
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	f := &flow{svc: s, to: to, cancel: cancel}
	f.waiting.Store(true)
	s.a.track(f)
	defer s.a.untrack(f)
	// Once it switches to another protocol, such as WebSocket, it counts by its data and no longer as
	// a request that waits for its answer.
	forward(&upgradable{ResponseWriter: w, switched: func(c net.Conn) net.Conn {
		f.waiting.Store(false)
		end()
		return &counted{Conn: c, l: l, to: to, ctx: ctx}
	}}, r.WithContext(ctx), to.addr(l.port))
}

// upgradable notices when the reverse proxy takes over the connection.
type upgradable struct {
	http.ResponseWriter
	switched func(net.Conn) net.Conn
}

func (u *upgradable) Unwrap() http.ResponseWriter { return u.ResponseWriter }

func (u *upgradable) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(u.ResponseWriter).Hijack()
	if err != nil {
		return c, rw, err
	}
	c = u.switched(&peeked{Conn: c, r: rw.Reader}) // what the caller sent early is in the reader
	return c, bufio.NewReadWriter(bufio.NewReader(c), bufio.NewWriter(c)), nil
}

// counted is the caller's side of a connection that counts by its data.
type counted struct {
	net.Conn
	l     *listener
	to    backend
	ctx   context.Context
	check time.Time
}

// Read passes on data from the caller only once the machine is certain to stay awake for it. After a
// quiet stretch it may have gone to sleep, with the connection still open.
func (c *counted) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n == 0 {
		return n, err
	}
	s := c.l.svc
	if time.Since(c.check) < time.Second {
		s.use()
		return n, err
	}
	ctx, done := c.l.hold(c.ctx)
	defer done()
	to, aerr := s.acquire(ctx, c.l.port, c.to.pod.UID)
	if aerr != nil {
		return 0, aerr
	}
	if to.pod.UID != c.to.pod.UID && (to.node != c.to.node || !s.still(c.to)) {
		return 0, errors.New("the pod behind this connection is gone")
	}
	c.check = time.Now()
	return n, err
}

func (c *counted) Write(b []byte) (int, error) {
	if len(b) > 0 {
		c.l.svc.useFromPod(c.to.node)
	}
	return c.Conn.Write(b)
}

// CloseWrite: the pod is done sending, and the caller may go on.
func (c *counted) CloseWrite() error {
	if cw, ok := under(c.Conn).(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return errors.ErrUnsupported
}

// still: the pod is there, even if a new connection would now get another one.
func (s *service) still(b backend) bool {
	p, err := s.a.pods.Pods(s.namespace).Get(b.pod.Name)
	return err == nil && p.UID == b.pod.UID && p.Status.PodIP == b.pod.Status.PodIP
}

func (l *listener) serveRaw(conn net.Conn) {
	defer conn.Close()
	s := l.svc
	hctx, done := l.hold(l.ctx)
	to, err := s.acquire(hctx, l.port, "")
	done()
	if err != nil {
		if l.ctx.Err() == nil {
			log.Printf("service %s: closed a held connection: %v", s.key(), err)
		}
		return
	}
	ctx, cancel := context.WithCancelCause(l.ctx)
	defer cancel(nil)
	up, err := dialer.DialContext(ctx, "tcp", to.addr(l.port))
	if err != nil {
		log.Printf("service %s: %v", s.key(), err)
		return
	}
	defer up.Close()
	f := s.a.track(&flow{svc: s, to: to, cancel: cancel})
	defer s.a.untrack(f)
	stop := context.AfterFunc(ctx, func() { conn.Close(); up.Close() })
	defer stop()

	caller := &counted{Conn: conn, l: l, to: to, ctx: ctx, check: time.Now()}
	var wg sync.WaitGroup
	wg.Go(func() { pipe(up, caller, cancel) })
	pipe(caller, up, cancel)
	wg.Wait()
}

// pipe copies one direction. When that side is finished, the other may go on.
func pipe(dst, src net.Conn, cancel context.CancelCauseFunc) {
	buf := buffers.Get().(*[]byte)
	defer buffers.Put(buf)
	// Hide ReadFrom and WriteTo, so every byte goes through the counting connection.
	_, err := io.CopyBuffer(struct{ io.Writer }{dst}, struct{ io.Reader }{src}, *buf)
	if err != nil {
		cancel(err)
		return
	}
	if cw, ok := under(dst).(interface{ CloseWrite() error }); ok {
		cw.CloseWrite()
	}
}

func under(c net.Conn) net.Conn {
	for {
		switch x := c.(type) {
		case *counted:
			c = x.Conn
		case *peeked:
			c = x.Conn
		default:
			return c
		}
	}
}

var buffers = sync.Pool{New: func() any { b := make([]byte, 32<<10); return &b }}

// dialer opens connections to pods. They have no keep-alives: those would end a silent connection while
// the machine sleeps, and the caller would connect again and wake it for nothing.
var dialer = &net.Dialer{Timeout: 10 * time.Second, KeepAlive: -1, KeepAliveConfig: net.KeepAliveConfig{Enable: false}}

func transport(set func(*http.Protocols)) *http.Transport {
	var p http.Protocols
	set(&p)
	return &http.Transport{DialContext: dialer.DialContext, Protocols: &p, DisableCompression: true,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     20 * time.Second} // well within the minute before any sleep, so none is used after one
}

var (
	http1 = transport(func(p *http.Protocols) { p.SetHTTP1(true) })
	http2 = transport(func(p *http.Protocols) { p.SetUnencryptedHTTP2(true) })
)

type target struct{}

// proxy passes a request on as it came. Whatever a proxy in front has said about the caller stays.
var proxy = &httputil.ReverseProxy{
	Rewrite: func(r *httputil.ProxyRequest) {
		r.Out.URL.Scheme, r.Out.URL.Host = "http", r.In.Context().Value(target{}).(string)
		r.Out.URL.RawQuery = r.In.URL.RawQuery
		r.Out.Host = r.In.Host
		for _, h := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
			if v, ok := r.In.Header[h]; ok {
				r.Out.Header[h] = v
			}
		}
		if ip, _, err := net.SplitHostPort(r.In.RemoteAddr); err == nil {
			r.Out.Header["X-Forwarded-For"] = []string{strings.Join(append(slices.Clone(r.In.Header["X-Forwarded-For"]), ip), ", ")}
		}
	},
	Transport:     sameProtocol{},
	FlushInterval: -1, // streamed answers go out as they come
	BufferPool:    bufferPool{},
	ErrorLog:      log.New(io.Discard, "", 0),
	ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
		if cause := context.Cause(r.Context()); cause != nil {
			err = cause
		}
		if !errors.Is(err, context.Canceled) { // the caller left
			log.Printf("%s %s: %v", r.Method, r.URL.Path, err)
		}
		w.WriteHeader(http.StatusBadGateway)
	},
}

type sameProtocol struct{}

func (sameProtocol) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Context().Value(isHTTP2{}) != nil {
		return http2.RoundTrip(r)
	}
	return http1.RoundTrip(r)
}

type isHTTP2 struct{}

type bufferPool struct{}

func (bufferPool) Get() []byte  { return *buffers.Get().(*[]byte) }
func (bufferPool) Put(b []byte) { buffers.Put(&b) }

func forward(w http.ResponseWriter, r *http.Request, addr string) {
	ctx := context.WithValue(r.Context(), target{}, addr)
	if r.ProtoMajor == 2 {
		ctx = context.WithValue(ctx, isHTTP2{}, true)
	}
	proxy.ServeHTTP(w, r.WithContext(ctx))
}
