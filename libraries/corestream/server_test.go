package corestream

import (
	"bytes"
	"fmt"
	"net"
	"testing"
	"time"
)

func TestServerQueriesDuringCatchupKeepFramesIntact(t *testing.T) {
	const blocks = 2000
	const queries = 500
	provider := newMockBlockProvider(1, 0)
	for i := uint32(1); i <= blocks; i++ {
		provider.AddBlock(i, bytes.Repeat([]byte{byte(i)}, 4096))
	}
	provider.SetLIB(blocks)
	server := NewServer(provider, ServerConfig{MaxClients: 1, HeartbeatInterval: time.Hour})
	conn, peer := net.Pipe()
	defer server.Close()
	defer peer.Close()
	go server.handleConnection(conn)

	if err := WriteMessage(peer, MsgTypeRequest, EncodeRequestMessage(&RequestMessage{StartBlock: 1})); err != nil {
		t.Fatal(err)
	}
	go func() {
		for id := uint64(1); id <= queries; id++ {
			if err := WriteMessage(peer, MsgTypeQueryState, EncodeQueryStateMessage(&QueryStateMessage{RequestID: id})); err != nil {
				return
			}
		}
	}()

	peer.SetReadDeadline(time.Now().Add(10 * time.Second))
	nextBlock, nextAnswer := uint32(1), uint64(1)
	for nextBlock <= blocks || nextAnswer <= queries {
		msgType, payload, err := ReadMessage(peer)
		if err != nil {
			t.Fatalf("read after %d blocks and %d answers: %v", nextBlock-1, nextAnswer-1, err)
		}
		if err := checkFrame(msgType, payload, &nextBlock, &nextAnswer); err != nil {
			t.Fatalf("after %d blocks and %d answers: %v", nextBlock-1, nextAnswer-1, err)
		}
	}
}

func checkFrame(msgType uint8, payload []byte, nextBlock *uint32, nextAnswer *uint64) error {
	switch msgType {
	case MsgTypeBlock:
		msg, err := DecodeBlockMessage(payload)
		if err != nil {
			return err
		}
		if msg.BlockNum != *nextBlock || !bytes.Equal(msg.Data, bytes.Repeat([]byte{byte(msg.BlockNum)}, 4096)) {
			return fmt.Errorf("block %d with %d bytes, want block %d", msg.BlockNum, len(msg.Data), *nextBlock)
		}
		*nextBlock++
	case MsgTypeQueryStateResponse:
		resp, err := DecodeQueryStateResponseMessage(payload)
		if err != nil {
			return err
		}
		if resp.RequestID != *nextAnswer {
			return fmt.Errorf("answer %d, want %d", resp.RequestID, *nextAnswer)
		}
		*nextAnswer++
	default:
		return fmt.Errorf("unexpected message type %d with %d bytes", msgType, len(payload))
	}
	return nil
}

func TestServerKeepsIdleDefaultClientPastReadTimeout(t *testing.T) {
	saved := clientReadTimeout
	clientReadTimeout = 1500 * time.Millisecond
	t.Cleanup(func() { clientReadTimeout = saved })

	provider := newMockBlockProvider(1, 100)
	server := NewServer(provider, ServerConfig{MaxClients: 2, HeartbeatInterval: 200 * time.Millisecond})
	sockPath := getTestSocketPath(t)
	if err := server.Listen(sockPath); err != nil {
		t.Fatal(err)
	}
	server.SetLiveMode(true)
	defer server.Close()

	client := NewClient(sockPath, DefaultClientConfig())
	if err := client.Connect(100); err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if blockNum, _, err := client.NextBlockWithTimeout(2 * time.Second); err != nil || blockNum != 100 {
		t.Fatalf("first block %d, err %v", blockNum, err)
	}

	time.Sleep(3 * clientReadTimeout)
	stats := server.GetStats()
	if stats.ClientCount != 1 || stats.Clients[0].ID != 1 {
		t.Fatalf("clients %+v, want the first connection still open", stats.Clients)
	}
}
