package cnet

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	// SSEHeaderProtocol identifies an SSE stream or POST push request for chisel.
	SSEHeaderProtocol = "X-Chisel-SSE"
	// SSEHeaderSession carries the session identifier linking the SSE downlink and POST uplink.
	SSEHeaderSession = "X-Chisel-Session"
)

type sseAddr struct {
	addr string
}

func (a sseAddr) Network() string { return "sse" }
func (a sseAddr) String() string  { return a.addr }

// SSEServerSession manages all active SSE sessions on the server.
type SSEServerManager struct {
	mu       sync.RWMutex
	sessions map[string]*sseServerConn
}

func NewSSEServerManager() *SSEServerManager {
	return &SSEServerManager{
		sessions: make(map[string]*sseServerConn),
	}
}

type sseServerConn struct {
	id         string
	remoteAddr string
	pr         *io.PipeReader
	pw         *io.PipeWriter
	writeCh    chan []byte
	closeOnce  sync.Once
	closed     chan struct{}
	writeMu    sync.Mutex
}

func (c *sseServerConn) Read(p []byte) (int, error) {
	return c.pr.Read(p)
}

func (c *sseServerConn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	buf := make([]byte, len(p))
	copy(buf, p)
	select {
	case <-c.closed:
		return 0, io.ErrClosedPipe
	case c.writeCh <- buf:
		return len(p), nil
	}
}

func (c *sseServerConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
		c.pr.Close()
		c.pw.Close()
	})
	return nil
}

func (c *sseServerConn) LocalAddr() net.Addr                { return sseAddr{"sse-server"} }
func (c *sseServerConn) RemoteAddr() net.Addr               { return sseAddr{c.remoteAddr} }
func (c *sseServerConn) SetDeadline(t time.Time) error      { return nil }
func (c *sseServerConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *sseServerConn) SetWriteDeadline(t time.Time) error { return nil }

// ServeStream establishes a new SSE downlink and invokes onConn with the resulting net.Conn.
// It blocks until the connection closes or the request context is done.
func (m *SSEServerManager) ServeStream(w http.ResponseWriter, r *http.Request, onConn func(net.Conn)) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	sid := r.Header.Get(SSEHeaderSession)
	if sid == "" {
		b := make([]byte, 16)
		_, _ = rand.Read(b)
		sid = hex.EncodeToString(b)
	}

	pr, pw := io.Pipe()
	conn := &sseServerConn{
		id:         sid,
		remoteAddr: r.RemoteAddr,
		pr:         pr,
		pw:         pw,
		writeCh:    make(chan []byte, 256),
		closed:     make(chan struct{}),
	}

	m.mu.Lock()
	m.sessions[sid] = conn
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.sessions, sid)
		m.mu.Unlock()
		conn.Close()
	}()

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set(SSEHeaderSession, sid)
	w.WriteHeader(http.StatusOK)
	// Send initial session comment/event so client & proxy flush headers immediately
	fmt.Fprintf(w, "event: session\ndata: %s\n\n", sid)
	flusher.Flush()

	go onConn(conn)

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-conn.closed:
			return
		case chunk := <-conn.writeCh:
			enc := base64.StdEncoding.EncodeToString(chunk)
			if _, err := fmt.Fprintf(w, "data: %s\n\n", enc); err != nil {
				return
			}
			flusher.Flush()
		case <-ticker.C:
			if _, err := fmt.Fprintf(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// ServePush handles an incoming HTTP POST pushing uplink data for an active SSE session.
func (m *SSEServerManager) ServePush(w http.ResponseWriter, r *http.Request) {
	sid := r.Header.Get(SSEHeaderSession)
	if sid == "" {
		sid = r.URL.Query().Get("sid")
	}
	m.mu.RLock()
	conn, ok := m.sessions[sid]
	m.mu.RUnlock()
	if !ok {
		http.Error(w, "session not found", http.StatusGone)
		return
	}
	defer r.Body.Close()

	// Support both raw binary body and base64-encoded lines
	if r.Header.Get("Content-Type") == "text/plain" {
		scanner := bufio.NewScanner(r.Body)
		scanner.Buffer(make([]byte, 64*1024), 2*1024*1024)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			raw, err := base64.StdEncoding.DecodeString(line)
			if err != nil {
				http.Error(w, "bad encoding", http.StatusBadRequest)
				return
			}
			conn.writeMu.Lock()
			_, werr := conn.pw.Write(raw)
			conn.writeMu.Unlock()
			if werr != nil {
				http.Error(w, "session closed", http.StatusGone)
				return
			}
		}
		if err := scanner.Err(); err != nil {
			http.Error(w, "read error", http.StatusBadRequest)
			return
		}
	} else {
		buf := make([]byte, 32*1024)
		for {
			n, rerr := r.Body.Read(buf)
			if n > 0 {
				conn.writeMu.Lock()
				_, werr := conn.pw.Write(buf[:n])
				conn.writeMu.Unlock()
				if werr != nil {
					http.Error(w, "session closed", http.StatusGone)
					return
				}
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				http.Error(w, "read error", http.StatusBadRequest)
				return
			}
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

// DialSSE establishes a client-side SSE downlink + HTTP POST uplink net.Conn.
func DialSSE(ctx context.Context, serverURL string, headers http.Header, httpClient *http.Client) (net.Conn, error) {
	// Convert ws:// or wss:// back to http:// or https://
	httpURL := serverURL
	if strings.HasPrefix(httpURL, "ws://") {
		httpURL = "http://" + strings.TrimPrefix(httpURL, "ws://")
	} else if strings.HasPrefix(httpURL, "wss://") {
		httpURL = "https://" + strings.TrimPrefix(httpURL, "wss://")
	}

	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	sid := hex.EncodeToString(b)

	streamCtx, cancel := context.WithCancel(ctx)
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, httpURL, nil)
	if err != nil {
		cancel()
		return nil, err
	}
	for k, vv := range headers {
		for _, v := range vv {
			req.Header.Add(k, v)
		}
	}
	if host := headers.Get("Host"); host != "" {
		req.Host = host
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")
	req.Header.Set(SSEHeaderProtocol, "stream")
	req.Header.Set(SSEHeaderSession, sid)

	resp, err := httpClient.Do(req)
	if err != nil {
		cancel()
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		cancel()
		return nil, fmt.Errorf("SSE handshake failed with status %s", resp.Status)
	}
	if srvSid := resp.Header.Get(SSEHeaderSession); srvSid != "" {
		sid = srvSid
	}

	pr, pw := io.Pipe()
	c := &sseClientConn{
		ctx:        streamCtx,
		cancel:     cancel,
		httpURL:    httpURL,
		sid:        sid,
		headers:    headers.Clone(),
		httpClient: httpClient,
		pr:         pr,
		pw:         pw,
		respBody:   resp.Body,
		writeCh:    make(chan []byte, 256),
		closed:     make(chan struct{}),
	}

	go c.readLoop()
	go c.writeLoop()

	return c, nil
}

type sseClientConn struct {
	ctx        context.Context
	cancel     context.CancelFunc
	httpURL    string
	sid        string
	headers    http.Header
	httpClient *http.Client
	pr         *io.PipeReader
	pw         *io.PipeWriter
	respBody   io.ReadCloser
	writeCh    chan []byte
	closeOnce  sync.Once
	closed     chan struct{}
}

func (c *sseClientConn) readLoop() {
	defer c.Close()
	scanner := bufio.NewScanner(c.respBody)
	scanner.Buffer(make([]byte, 64*1024), 2*1024*1024)
	var curEvent string
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			curEvent = ""
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "event:") {
			curEvent = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			continue
		}
		if strings.HasPrefix(line, "data:") {
			data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if curEvent == "session" {
				continue
			}
			raw, err := base64.StdEncoding.DecodeString(data)
			if err != nil {
				c.pw.CloseWithError(err)
				return
			}
			if _, err := c.pw.Write(raw); err != nil {
				return
			}
		}
	}
	if err := scanner.Err(); err != nil {
		c.pw.CloseWithError(err)
	} else {
		c.pw.CloseWithError(io.EOF)
	}
}

func (c *sseClientConn) writeLoop() {
	defer c.Close()
	for {
		select {
		case <-c.closed:
			return
		case first, ok := <-c.writeCh:
			if !ok {
				return
			}
			// Coalesce any immediately queued frames into a single POST batch to minimize HTTP overhead
			var batch bytes.Buffer
			batch.WriteString(base64.StdEncoding.EncodeToString(first))
			batch.WriteByte('\n')
		coalesce:
			for i := 0; i < 32 && batch.Len() < 256*1024; i++ {
				select {
				case next := <-c.writeCh:
					batch.WriteString(base64.StdEncoding.EncodeToString(next))
					batch.WriteByte('\n')
				default:
					break coalesce
				}
			}
			if err := c.sendBatch(batch.Bytes()); err != nil {
				c.pr.CloseWithError(err)
				return
			}
		}
	}
}

func (c *sseClientConn) sendBatch(payload []byte) error {
	req, err := http.NewRequestWithContext(c.ctx, http.MethodPost, c.httpURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	for k, vv := range c.headers {
		for _, v := range vv {
			req.Header.Add(k, v)
		}
	}
	if host := c.headers.Get("Host"); host != "" {
		req.Host = host
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set(SSEHeaderProtocol, "push")
	req.Header.Set(SSEHeaderSession, c.sid)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return errors.New("SSE push failed: " + resp.Status)
	}
	return nil
}

func (c *sseClientConn) Read(p []byte) (int, error) {
	return c.pr.Read(p)
}

func (c *sseClientConn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	buf := make([]byte, len(p))
	copy(buf, p)
	select {
	case <-c.closed:
		return 0, io.ErrClosedPipe
	case c.writeCh <- buf:
		return len(p), nil
	}
}

func (c *sseClientConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
		c.cancel()
		c.respBody.Close()
		c.pr.Close()
		c.pw.Close()
	})
	return nil
}

func (c *sseClientConn) LocalAddr() net.Addr                { return sseAddr{"sse-client"} }
func (c *sseClientConn) RemoteAddr() net.Addr               { return sseAddr{c.httpURL} }
func (c *sseClientConn) SetDeadline(t time.Time) error      { return nil }
func (c *sseClientConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *sseClientConn) SetWriteDeadline(t time.Time) error { return nil }
