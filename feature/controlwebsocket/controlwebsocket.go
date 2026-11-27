// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

// Package controlwebsocket registers a fallback for native clients to reach
// the control server inside a WebSocket, as browsers do, when the HTTP upgrade
// to the control protocol is refused. This gets through HTTP proxies that
// intercept TLS and allow WebSocket upgrades but block others, as in some
// sandboxes for AI agents. It is the control connection's counterpart of
// feature/derpwebsocket: with only that one, a node behind such a proxy can
// relay packets but can never log in.
//
// Neither tailscaled nor tsnet links it in. Programs that want it must
// import it themselves.
//
// On js/wasm, where the control client always uses WebSockets, importing it
// does nothing.
package controlwebsocket
