// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

//go:build !js

package controlwebsocket

import (
	"context"
	"encoding/base64"
	"net"
	"net/http"
	"net/url"

	"github.com/coder/websocket"
	"tailscale.com/control/controlhttp"
	"tailscale.com/control/controlhttp/controlhttpcommon"
	"tailscale.com/feature"
	"tailscale.com/net/wsconn"
)

func init() {
	if !feature.Register("controlwebsocket") {
		return
	}
	controlhttp.HookDialWebsocket.Set(dial)
}

// dial makes a WebSocket connection to the control server's upgrade URL u
// using tr, which controlhttp has set up with the dialer, proxy and TLS
// settings of the HTTP upgrade attempt that was just refused. The Noise
// handshake initiation message goes in the query string, as it does from the
// js/wasm client, because a WebSocket handshake can't carry extra headers
// everywhere. It returns a net.Conn that carries the rest of the handshake
// and the control protocol in binary WebSocket messages.
func dial(ctx context.Context, tr *http.Transport, u *url.URL, init []byte) (net.Conn, error) {
	wsURL := *u
	switch u.Scheme {
	case "https":
		wsURL.Scheme = "wss"
	default:
		wsURL.Scheme = "ws"
	}
	wsURL.RawQuery = url.Values{
		controlhttpcommon.HandshakeHeaderName: []string{base64.StdEncoding.EncodeToString(init)},
	}.Encode()
	wc, _, err := websocket.Dial(ctx, wsURL.String(), &websocket.DialOptions{
		HTTPClient:   &http.Client{Transport: tr},
		Subprotocols: []string{controlhttpcommon.UpgradeHeaderValue},
		// Noise messages don't compress.
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		return nil, err
	}
	return wsconn.NetConn(context.Background(), wc, websocket.MessageBinary, wsURL.String()), nil
}
