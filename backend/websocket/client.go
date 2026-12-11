package websocket

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type clientStatus int

const (
	userOnline clientStatus = iota + 1
	userPlaying
	userMatching
)

type clientRole int

const (
	// 0表示没有角色，1表示红方，2表示黑方
	roleNone clientRole = iota
	roleRed
	roleBlack
)

const (
	// clientSendBuffer 是每个连接发送队列的长度。
	// 队列满说明客户端消费过慢，直接断开而不是阻塞 Hub。
	clientSendBuffer = 256
	// writeWait 是单条消息（含 ping）的写超时。
	writeWait = 10 * time.Second
)

// connSession 表示一次具体的 WebSocket 连接。
// 重连时 Client 会切换到新的 session，旧 session 会被关闭，
// 因此旧连接的读写 goroutine 不会影响新连接。
type connSession struct {
	conn      *websocket.Conn
	send      chan []byte
	done      chan struct{}
	closeOnce sync.Once
}

func newConnSession(conn *websocket.Conn) *connSession {
	return &connSession{
		conn: conn,
		send: make(chan []byte, clientSendBuffer),
		done: make(chan struct{}),
	}
}

// close 关闭会话。可以安全地重复调用。
func (s *connSession) close() {
	s.closeOnce.Do(func() {
		close(s.done)
		_ = s.conn.Close()
	})
}

func (s *connSession) write(messageType int, data []byte) error {
	if err := s.conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}
	return s.conn.WriteMessage(messageType, data)
}

type Client struct {
	Id       int
	Status   clientStatus
	RoomId   int
	Role     clientRole // 角色
	LastPong time.Time  // 上次收到PONG的时间
	Username string     // 用户名

	// sessionMu 只保护 session 指针，避免重连时旧连接继续写入。
	sessionMu sync.Mutex
	session   *connSession
}

func NewClient(id int, username string) *Client {
	return &Client{
		Id:       id,
		Status:   userOnline,
		RoomId:   -1,
		Role:     roleNone,
		LastPong: time.Now(),
		Username: username,
	}
}

// attach 为客户端绑定一条新连接，并关闭旧连接。
// 返回的新 session 用于启动对应的写协程。
func (c *Client) attach(conn *websocket.Conn) *connSession {
	s := newConnSession(conn)

	c.sessionMu.Lock()
	old := c.session
	c.session = s
	c.sessionMu.Unlock()

	if old != nil {
		old.close()
	}
	return s
}

func (c *Client) currentSession() *connSession {
	c.sessionMu.Lock()
	defer c.sessionMu.Unlock()
	return c.session
}

func (c *Client) isCurrentSession(s *connSession) bool {
	c.sessionMu.Lock()
	defer c.sessionMu.Unlock()
	return c.session == s
}

// closeSession 关闭当前连接（用于注销）。
func (c *Client) closeSession() {
	if s := c.currentSession(); s != nil {
		s.close()
	}
}

// sendMessage 只做序列化和入队，绝不直接写连接。
// 所有写操作都由 writePump 单协程完成，满足 Gorilla 的单写者约束。
func (c *Client) sendMessage(message any) error {
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("序列化消息失败: %w", err)
	}
	return c.enqueue(data)
}

func (c *Client) enqueue(data []byte) error {
	s := c.currentSession()
	if s == nil {
		return fmt.Errorf("客户端未连接")
	}

	select {
	case <-s.done:
		return fmt.Errorf("连接已关闭")
	default:
	}

	select {
	case s.send <- data:
		return nil
	default:
		// 慢客户端：写队列已满，主动断开，避免拖垮整个 Hub。
		s.close()
		return fmt.Errorf("客户端发送队列已满，连接已关闭")
	}
}

// writePump 是该连接唯一的写者，负责发送业务消息与心跳 ping。
func (c *Client) writePump(s *connSession) {
	ticker := time.NewTicker(HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case data := <-s.send:
			if err := s.write(websocket.TextMessage, data); err != nil {
				s.close()
				return
			}
		case <-ticker.C:
			if err := s.write(websocket.PingMessage, nil); err != nil {
				s.close()
				return
			}
		case <-s.done:
			return
		}
	}
}

func (c *Client) startPlay(role clientRole) {
	c.Role = role
	c.Status = userPlaying
}

// sendMessage 直接写入目标连接的有界发送队列。
// 入队本身是线程安全的，不需要再经过 Hub 命令队列。
func (ch *ChessHub) sendMessage(client *Client, message any) {
	if client == nil {
		return
	}
	_ = client.sendMessage(message)
}

// 新增：处理悔棋请求（转发给对手）
func (ch *ChessHub) handleRegretRequest(requester *Client) {
	ch.mu.Lock()
	room, ok := ch.Rooms[requester.RoomId]
	ch.mu.Unlock()
	if !ok {
		requester.sendMessage(NormalMessage{
			BaseMessage: BaseMessage{Type: messageError},
			Message:     "房间不存在",
		})
		return
	}

	// 确定对手
	var opponent *Client
	if room.Current == requester {
		opponent = room.Next
	} else {
		opponent = room.Current
	}
	if opponent == nil {
		requester.sendMessage(NormalMessage{
			BaseMessage: BaseMessage{Type: messageError},
			Message:     "对手不存在",
		})
		return
	}

	// 向对手发送悔棋请求
	opponent.sendMessage(NormalMessage{
		BaseMessage: BaseMessage{Type: messageRegretRequest},
		Message:     "对方请求悔棋",
	})
}

// 新增：处理悔棋响应（同步双方状态）
func (ch *ChessHub) handleRegretResponse(responder *Client, accepted bool) {
	ch.mu.Lock()
	room, ok := ch.Rooms[responder.RoomId]
	ch.mu.Unlock()
	if !ok {
		responder.sendMessage(NormalMessage{
			BaseMessage: BaseMessage{Type: messageError},
			Message:     "房间不存在",
		})
		return
	}

	// 确定悔棋请求发起方
	var requester *Client
	if room.Current == responder {
		requester = room.Next
	} else {
		requester = room.Current
	}
	if requester == nil {
		responder.sendMessage(NormalMessage{
			BaseMessage: BaseMessage{Type: messageError},
			Message:     "请求方不存在",
		})
		return
	}

	if accepted {
		// 同意悔棋：同步双方执行悔棋，更新房间历史记录
		// 根据前端逻辑：
		// - 如果悔棋请求方与当前要行子的一致（requester == room.Current），则需要移除两步记录，
		//   悔棋后仍然轮到请求方走子；
		// - 否则只移除一步记录，悔棋后轮到请求方走子。
		room.mu.Lock()
		// 重新计算请求方和对手（注意：requester 已在上方推断）
		var opponent *Client
		if room.Current == requester {
			opponent = room.Next
		} else {
			opponent = room.Current
		}

		// 决定要移除的步数
		toRemove := 2
		if requester == room.Current {
			toRemove = 4
		}
		for i := 0; i < toRemove && len(room.History) > 0; i++ {
			room.History = room.History[:len(room.History)-1]
		}

		// 设置新的轮次：悔棋后应轮到请求方走子
		room.Current = requester
		room.Next = opponent
		room.mu.Unlock()

		// 通知请求方执行悔棋（前端会根据本地状态执行相应步数）
		respMsg := RegretResponseMessage{
			BaseMessage: BaseMessage{Type: messageRegretResponse},
			Accepted:    true,
		}
		requester.sendMessage(respMsg)
		if room.Current == responder {
			room.Current = requester
			room.Next = responder
		}
	} else {
		// 拒绝悔棋：仅通知请求方
		requester.sendMessage(RegretResponseMessage{
			BaseMessage: BaseMessage{Type: messageRegretResponse},
			Accepted:    false,
		})
	}
}

// 新增：处理和棋请求（转发给对手）
func (ch *ChessHub) handleDrawRequest(requester *Client) {
	ch.mu.Lock()
	room, ok := ch.Rooms[requester.RoomId]
	ch.mu.Unlock()
	if !ok {
		requester.sendMessage(NormalMessage{
			BaseMessage: BaseMessage{Type: messageError},
			Message:     "房间不存在",
		})
		return
	}

	var opponent *Client
	if room.Current == requester {
		opponent = room.Next
	} else {
		opponent = room.Current
	}
	if opponent == nil {
		requester.sendMessage(NormalMessage{
			BaseMessage: BaseMessage{Type: messageError},
			Message:     "对手不存在",
		})
		return
	}

	// 向对手发送和棋请求（使用 NormalMessage 携带类型）
	opponent.sendMessage(NormalMessage{
		BaseMessage: BaseMessage{Type: messageDrawRequest},
		Message:     "对方请求和棋",
	})
}

// 新增：处理和棋响应（若同意则结束为和棋）
func (ch *ChessHub) handleDrawResponse(responder *Client, accepted bool) {
	ch.mu.Lock()
	room, ok := ch.Rooms[responder.RoomId]
	ch.mu.Unlock()
	if !ok {
		responder.sendMessage(NormalMessage{
			BaseMessage: BaseMessage{Type: messageError},
			Message:     "房间不存在",
		})
		return
	}

	// 确定请求方
	var requester *Client
	if room.Current == responder {
		requester = room.Next
	} else {
		requester = room.Current
	}
	if requester == nil {
		responder.sendMessage(NormalMessage{
			BaseMessage: BaseMessage{Type: messageError},
			Message:     "请求方不存在",
		})
		return
	}

	// 通知请求方和棋响应
	respMsg := DrawResponseMessage{
		BaseMessage: BaseMessage{Type: messageDrawResponse},
		Accepted:    accepted,
	}
	requester.sendMessage(respMsg)

	if accepted {
		// 若同意，统一交由 commandEnd 处理（负责通知双方、持久化与清理）
		ch.commands <- hubCommand{
			commandType: commandEnd,
			client:      requester,
			payload:     roleNone,
		}
	}
}
