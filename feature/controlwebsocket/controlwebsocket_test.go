// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

//go:build !js

package controlwebsocket

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"tailscale.com/control/controlbase"
	"tailscale.com/control/controlhttp"
	"tailscale.com/control/controlhttp/controlhttpcommon"
	"tailscale.com/control/controlhttp/controlhttpserver"
	"tailscale.com/health"
	"tailscale.com/net/netmon"
	"tailscale.com/net/tsdial"
	"tailscale.com/types/key"
	"tailscale.com/util/eventbus/eventbustest"
)

const testProtocolVersion = 1

// testServer is a control server that counts its upgrade requests and can
// refuse "Upgrade: tailscale-control-protocol" like some HTTP proxies do.
type testServer struct {
	dialer       *controlhttp.Dialer
	serverKey    key.MachinePrivate
	blockControl atomic.Bool  // whether to refuse the control protocol upgrade
	blockWS      atomic.Bool  // whether to refuse "Upgrade: websocket"
	ctrlUpgrades atomic.Int32 // control protocol upgrade requests, refused or not
	wsUpgrades   atomic.Int32 // "Upgrade: websocket" requests, refused or not
	conns        chan *controlbase.Conn
}

func newTestServer(t *testing.T, blockControl bool) *testServer {
	ts := &testServer{serverKey: key.NewMachine(), conns: make(chan *controlbase.Conn, 4)}
	ts.blockControl.Store(blockControl)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch strings.ToLower(r.Header.Get("Upgrade")) {
		case controlhttpcommon.UpgradeHeaderValue:
			ts.ctrlUpgrades.Add(1)
			if ts.blockControl.Load() {
				http.Error(w, "control upgrade blocked", http.StatusForbidden)
				return
			}
		case "websocket":
			ts.wsUpgrades.Add(1)
			if ts.blockWS.Load() {
				http.Error(w, "WebSocket upgrade blocked", http.StatusForbidden)
				return
			}
		}
		conn, err := controlhttpserver.AcceptHTTP(context.Background(), w, r, ts.serverKey, nil)
		if err != nil {
			t.Logf("AcceptHTTP: %v", err)
			return
		}
		ts.conns <- conn
	}))
	t.Cleanup(srv.Close)

	netMon := netmon.NewStatic()
	dialer := tsdial.NewDialer(netMon)
	dialer.SetBus(eventbustest.NewBus(t))
	ts.dialer = &controlhttp.Dialer{
		Hostname:        "localhost",
		HTTPPort:        strconv.Itoa(srv.Listener.Addr().(*net.TCPAddr).Port),
		HTTPSPort:       controlhttp.NoPort,
		MachineKey:      key.NewMachine(),
		ControlKey:      ts.serverKey.Public(),
		NetMon:          netMon,
		ProtocolVersion: testProtocolVersion,
		Dialer:          dialer.SystemDial,
		Logf:            t.Logf,
		HealthTracker:   health.NewTracker(eventbustest.NewBus(t)),
	}
	return ts
}

// roundTrip dials the control server and checks that the two ends agree on
// who they are and can exchange data over the resulting connection.
func (ts *testServer) roundTrip(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cc, err := ts.dialer.Dial(ctx)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cc.Close()
	var sc *controlbase.Conn
	select {
	case sc = <-ts.conns:
	case <-ctx.Done():
		t.Fatal("server never accepted the connection")
	}
	defer sc.Close()
	if got, want := cc.Peer(), ts.serverKey.Public(); got != want {
		t.Errorf("client sees server key %v; want %v", got, want)
	}
	if got, want := sc.Peer(), ts.dialer.MachineKey.Public(); got != want {
		t.Errorf("server sees client key %v; want %v", got, want)
	}
	if got := sc.ProtocolVersion(); got != testProtocolVersion {
		t.Errorf("server sees protocol version %d; want %d", got, testProtocolVersion)
	}
	const msg = "hello over the fallback"
	go io.WriteString(cc, msg)
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(sc, buf); err != nil {
		t.Fatalf("server read: %v", err)
	}
	if string(buf) != msg {
		t.Errorf("server read %q; want %q", buf, msg)
	}
	go io.WriteString(sc, msg)
	if _, err := io.ReadFull(cc, buf); err != nil {
		t.Fatalf("client read: %v", err)
	}
	if string(buf) != msg {
		t.Errorf("client read %q; want %q", buf, msg)
	}
}

// TestFallback tests that a client whose control protocol upgrade is refused
// connects over a WebSocket instead.
func TestFallback(t *testing.T) {
	ts := newTestServer(t, true)
	ts.roundTrip(t)
	if got := ts.ctrlUpgrades.Load(); got != 1 {
		t.Errorf("control upgrade requests = %d; want 1", got)
	}
	if got := ts.wsUpgrades.Load(); got != 1 {
		t.Errorf("WebSocket upgrade requests = %d; want 1", got)
	}
}

// TestNoFallbackNeeded tests that a client whose control protocol upgrade
// works doesn't try a WebSocket.
func TestNoFallbackNeeded(t *testing.T) {
	ts := newTestServer(t, false)
	ts.roundTrip(t)
	if got := ts.wsUpgrades.Load(); got != 0 {
		t.Errorf("WebSocket upgrade requests = %d; want 0", got)
	}
}

// TestFallbackAlsoBlocked tests that when both upgrades are refused, Dial
// tries the WebSocket and then fails.
func TestFallbackAlsoBlocked(t *testing.T) {
	ts := newTestServer(t, true)
	ts.blockWS.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cc, err := ts.dialer.Dial(ctx)
	if err == nil {
		cc.Close()
		t.Fatal("Dial succeeded; want an error")
	}
	if got := ts.wsUpgrades.Load(); got < 1 {
		t.Errorf("WebSocket upgrade requests = %d; want at least 1", got)
	}
}
