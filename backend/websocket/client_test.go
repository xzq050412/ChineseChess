package websocket

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type seqMessage struct {
	Seq int `json:"seq"`
}

var testUpgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// startTestSession 建立一对真实 WebSocket 连接，并在服务端启动 writePump。
func startTestSession(t *testing.T) (*Client, *websocket.Conn) {
	t.Helper()

	serverConnCh := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
	}))

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	clientConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		srv.Close()
		t.Fatalf("dial failed: %v", err)
	}

	serverConn := <-serverConnCh
	client := NewClient(1, "tester")
	session := client.attach(serverConn)
	go client.writePump(session)

	t.Cleanup(func() {
		client.closeSession()
		_ = clientConn.Close()
		srv.Close()
	})

	return client, clientConn
}

func TestWritePumpPreservesOrder(t *testing.T) {
	client, conn := startTestSession(t)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))

	const total = 100
	for i := 0; i < total; i++ {
		if err := client.sendMessage(seqMessage{Seq: i}); err != nil {
			t.Fatalf("send %d failed: %v", i, err)
		}
	}

	for i := 0; i < total; i++ {
		var msg seqMessage
		if err := conn.ReadJSON(&msg); err != nil {
			t.Fatalf("read %d failed: %v", i, err)
		}
		if msg.Seq != i {
			t.Fatalf("order mismatch: want %d, got %d", i, msg.Seq)
		}
	}
}

func TestConcurrentSendersAreSerialized(t *testing.T) {
	client, conn := startTestSession(t)
	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))

	const senders = 4
	const perSender = 50
	const total = senders * perSender

	// 消费者必须与发送并发运行：发送队列是有界的，
	// 只发不读会把“瞬时突发”误判成慢客户端。
	seen := make([]bool, total)
	readResult := make(chan error, 1)
	go func() {
		for i := 0; i < total; i++ {
			var msg seqMessage
			if err := conn.ReadJSON(&msg); err != nil {
				readResult <- err
				return
			}
			if msg.Seq < 0 || msg.Seq >= total || seen[msg.Seq] {
				readResult <- fmt.Errorf("unexpected or duplicate seq: %d", msg.Seq)
				return
			}
			seen[msg.Seq] = true
		}
		readResult <- nil
	}()

	var wg sync.WaitGroup
	wg.Add(senders)
	for s := 0; s < senders; s++ {
		go func(base int) {
			defer wg.Done()
			for i := 0; i < perSender; i++ {
				if err := client.sendMessage(seqMessage{Seq: base + i}); err != nil {
					t.Errorf("send failed: %v", err)
					return
				}
			}
		}(s * perSender)
	}
	wg.Wait()

	select {
	case err := <-readResult:
		if err != nil {
			t.Fatalf("read failed: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for messages")
	}
}

func TestEnqueueRejectsWhenBufferFull(t *testing.T) {
	serverConnCh := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	clientConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer clientConn.Close()

	serverConn := <-serverConnCh
	client := NewClient(1, "tester")
	session := client.attach(serverConn)
	defer client.closeSession()

	// 不启动 writePump，模拟消费停滞的客户端。
	for i := 0; i < clientSendBuffer; i++ {
		if err := client.sendMessage(seqMessage{Seq: i}); err != nil {
			t.Fatalf("enqueue %d should succeed, got %v", i, err)
		}
	}
	if err := client.sendMessage(seqMessage{Seq: clientSendBuffer}); err == nil {
		t.Fatal("expected error when send buffer is full")
	}

	select {
	case <-session.done:
	case <-time.After(2 * time.Second):
		t.Fatal("slow client session should be closed")
	}
}

func TestAttachClosesPreviousSession(t *testing.T) {
	serverConnCh := make(chan *websocket.Conn, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	dial := func() *websocket.Conn {
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("dial failed: %v", err)
		}
		return conn
	}

	firstClient := dial()
	defer firstClient.Close()
	first := <-serverConnCh

	client := NewClient(1, "tester")
	firstSession := client.attach(first)

	secondClient := dial()
	defer secondClient.Close()
	second := <-serverConnCh
	client.attach(second)

	select {
	case <-firstSession.done:
	case <-time.After(2 * time.Second):
		t.Fatal("old session was not closed after attach")
	}
}
