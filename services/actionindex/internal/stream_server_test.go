package internal

import (
	"context"
	"encoding/binary"
	"net"
	"net/http"
	"testing"
	"time"

	"nhooyr.io/websocket"
)

func newBothListenersServer(t *testing.T, maxClients int) (*StreamServer, *ActionBroadcaster, string, string) {
	t.Helper()
	b := NewActionBroadcaster()
	b.SetLiveMode(true)
	srv := NewStreamServer(b, nil, nil, nil, maxClients, 30, 4)
	if err := srv.StartWebSocket("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := srv.StartTCP("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	return srv, b, "ws://" + srv.wsServer.Addr().String() + "/stream", srv.tcpServer.listener.Addr().String()
}

func waitForClientCount(t *testing.T, srv *StreamServer, n int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for srv.ClientCount() != n {
		if time.Now().After(deadline) {
			t.Fatalf("client count = %d, want %d", srv.ClientCount(), n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestStreamMaxClients_WebSocketClientFillsTCPListener(t *testing.T) {
	srv, b, wsURL, tcpAddr := newBothListenersServer(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ws := dialAndSubscribe(t, ctx, wsURL)
	defer ws.Close(websocket.StatusNormalClosure, "done")
	waitForSubscribers(t, b, 1)

	conn, err := net.Dial("tcp", tcpAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))

	msgType, payload, err := srv.tcpServer.readMessage(conn)
	if err != nil {
		t.Fatalf("read refusal: %v", err)
	}
	if msgType != MsgTypeActionError || len(payload) < 2 || binary.LittleEndian.Uint16(payload) != ActionErrorMaxClients {
		t.Fatalf("got message type %d payload %q, want max clients error", msgType, payload)
	}
}

func TestStreamMaxClients_TCPClientFillsWebSocketListener(t *testing.T) {
	srv, _, wsURL, tcpAddr := newBothListenersServer(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := net.Dial("tcp", tcpAddr)
	if err != nil {
		t.Fatal(err)
	}
	waitForClientCount(t, srv, 1)

	_, resp, err := websocket.Dial(ctx, wsURL, nil)
	if err == nil {
		t.Fatal("WebSocket dial succeeded with the TCP client holding the only slot")
	}
	if resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("dial error %v, response %v, want 503", err, resp)
	}

	conn.Close()
	waitForClientCount(t, srv, 0)

	ws := dialAndSubscribe(t, ctx, wsURL)
	defer ws.Close(websocket.StatusNormalClosure, "done")
	waitForClientCount(t, srv, 1)
}

func TestStreamServer_AcquireClientSlotStopsAtMax(t *testing.T) {
	srv := NewStreamServer(NewActionBroadcaster(), nil, nil, nil, 2, 30, 4)
	if !srv.acquireClientSlot() || !srv.acquireClientSlot() {
		t.Fatal("first two slots refused")
	}
	if srv.acquireClientSlot() {
		t.Fatal("third slot granted with max 2")
	}
	srv.releaseClientSlot()
	if !srv.acquireClientSlot() {
		t.Fatal("released slot not reusable")
	}
}

func TestStreamFailedFirstHeartbeat(t *testing.T) {
	server := NewStreamServer(NewActionBroadcaster(), nil, nil, nil, 1, 30, 4)
	ts := NewStreamTCPServer(server)
	defer ts.Close()
	a, b := net.Pipe()
	defer b.Close()
	done := make(chan struct{})
	go func() {
		ts.handleConnection(a)
		close(done)
	}()
	payload := make([]byte, 23)
	binary.LittleEndian.PutUint16(payload[8:], 1)
	binary.LittleEndian.PutUint64(payload[15:], 1)
	if err := ts.writeMessage(b, MsgTypeActionSubscribe, payload); err != nil {
		t.Fatal(err)
	}
	b.Close()
	select {
	case <-done:
		if ts.nextID.Load() != 1 || len(ts.clients) != 0 {
			t.Fatalf("registered %d, remaining %d", ts.nextID.Load(), len(ts.clients))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("failed heartbeat did not end the connection")
	}
}
