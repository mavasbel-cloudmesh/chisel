package e2e_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"testing"
	"time"

	chclient "github.com/jpillora/chisel/client"
	chserver "github.com/jpillora/chisel/server"
)

func TestBase(t *testing.T) {
	tmpPort := availablePort()
	//setup server, client, fileserver
	teardown := simpleSetup(t,
		&chserver.Config{},
		&chclient.Config{
			Remotes: []string{tmpPort + ":$FILEPORT"},
		})
	defer teardown()
	//test remote
	result, err := post("http://localhost:"+tmpPort, "foo")
	if err != nil {
		t.Fatal(err)
	}
	if result != "foo!" {
		t.Fatalf("expected exclamation mark added")
	}
}

func TestReverse(t *testing.T) {
	tmpPort := availablePort()
	//setup server, client, fileserver
	teardown := simpleSetup(t,
		&chserver.Config{
			Reverse: true,
		},
		&chclient.Config{
			Remotes: []string{"R:" + tmpPort + ":$FILEPORT"},
		})
	defer teardown()
	//test remote (this goes through the server and out the client)
	result, err := post("http://localhost:"+tmpPort, "foo")
	if err != nil {
		t.Fatal(err)
	}
	if result != "foo!" {
		t.Fatalf("expected exclamation mark added")
	}
}

func TestBaseSSE(t *testing.T) {
	tmpPort := availablePort()
	teardown := simpleSetup(t,
		&chserver.Config{},
		&chclient.Config{
			Transport: "sse",
			Remotes:   []string{tmpPort + ":$FILEPORT"},
		})
	defer teardown()
	result, err := post("http://localhost:"+tmpPort, "foo")
	if err != nil {
		t.Fatal(err)
	}
	if result != "foo!" {
		t.Fatalf("expected exclamation mark added")
	}
}

func TestReverseSSE(t *testing.T) {
	tmpPort := availablePort()
	teardown := simpleSetup(t,
		&chserver.Config{
			Reverse: true,
		},
		&chclient.Config{
			Transport: "sse",
			Remotes:   []string{"R:" + tmpPort + ":$FILEPORT"},
		})
	defer teardown()
	result, err := post("http://localhost:"+tmpPort, "foo")
	if err != nil {
		t.Fatal(err)
	}
	if result != "foo!" {
		t.Fatalf("expected exclamation mark added")
	}
}

func TestAutoFallbackSSE(t *testing.T) {
	tmpPort := availablePort()
	// Start server, then put a reverse proxy in front of it that rejects WebSocket upgrades with 403 Forbidden
	s, err := chserver.NewServer(&chserver.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sPort := availablePort()
	if err := s.Start("127.0.0.1", sPort); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Middlebox proxy that rejects Upgrade: websocket
	middleboxPort := availablePort()
	targetURL, _ := url.Parse("http://127.0.0.1:" + sPort)
	rp := httputil.NewSingleHostReverseProxy(targetURL)
	rp.FlushInterval = -1
	mbServer := &http.Server{
		Addr: "127.0.0.1:" + middleboxPort,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Upgrade") != "" {
				http.Error(w, "DPI blocked WebSocket", http.StatusForbidden)
				return
			}
			rp.ServeHTTP(w, r)
		}),
	}
	go mbServer.ListenAndServe()
	defer mbServer.Close()

	// File server target
	fPort := availablePort()
	fs := &http.Server{
		Addr: "127.0.0.1:" + fPort,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			w.Write([]byte(string(b) + "!"))
		}),
	}
	go fs.ListenAndServe()
	defer fs.Close()

	c, err := chclient.NewClient(&chclient.Config{
		Server:    "http://127.0.0.1:" + middleboxPort,
		Transport: "auto",
		Remotes:   []string{tmpPort + ":127.0.0.1:" + fPort},
	})
	if err != nil {
		t.Fatal(err)
	}
	go c.Run()
	defer c.Close()

	// Wait for client ready
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if !c.Ready(ctx) {
		t.Fatal("client did not become ready via SSE fallback")
	}

	result, err := post("http://localhost:"+tmpPort, "dpi-bypass")
	if err != nil {
		t.Fatal(err)
	}
	if result != "dpi-bypass!" {
		t.Fatalf("unexpected response: %q", result)
	}
}
