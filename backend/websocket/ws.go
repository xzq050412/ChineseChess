package websocket

import (
	"fmt"
	"log"

	"github.com/gin-gonic/gin"

	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"chinese-chess-backend/database"
	"chinese-chess-backend/dto"
	"chinese-chess-backend/dto/room"
	dtouser "chinese-chess-backend/dto/user"
	modeluser "chinese-chess-backend/model/user"
	"chinese-chess-backend/service"
	"chinese-chess-backend/utils"
	"slices"
)

const (
	HeartbeatInterval = 5 * time.Second  // 发送心跳的间隔
	HeartbeatTimeout  = 30 * time.Second // 心跳超时时间
	ReconnectGrace    = 8 * time.Second  // 断线后等待重连的宽限时间
)

var upgrader = &websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	// 允许所有CORS请求，生产环境应该限制
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type ChessHub struct {
	Rooms      map[int](*ChessRoom)
	Clients    map[int]*Client
	commands   chan hubCommand
	spareRooms []room.RoomInfo // 有空位的房间id
	mu         sync.Mutex
	pool       *utils.WorkerPool
	matchPool  [](*Client)
	// 记录断开后的延迟删除定时器，以支持短时重连
	disconnectTimers map[int]*time.Timer
}

// DefaultHub 可供其他包调用（例如在消息保存后推送到在线用户）
var DefaultHub *ChessHub

func NewChessHub() *ChessHub {
	pool := utils.NewWorkerPool()
	hub := &ChessHub{
		Rooms:            make(map[int](*ChessRoom)),
		Clients:          make(map[int]*Client),
		commands:         make(chan hubCommand, 1024),
		spareRooms:       make([]room.RoomInfo, 0),
		mu:               sync.Mutex{},
		pool:             pool,
		disconnectTimers: make(map[int]*time.Timer),
	}
	pool.Start()

	// 设置为默认 Hub，路由初始化时会创建一个实例并可被控制器调用
	DefaultHub = hub

	return hub
}

// SendToUser 将消息直接发送到指定用户（如果在线）
func (ch *ChessHub) SendToUser(userID int, message interface{}) error {
	ch.mu.Lock()
	client, ok := ch.Clients[userID]
	ch.mu.Unlock()
	if !ok || client == nil {
		return fmt.Errorf("user %d not online", userID)
	}
	return client.sendMessage(message)
}

func (ch *ChessHub) Run() {
	go func() {
		for err := range ch.pool.ErrChan {
			log.Printf("Worker pool error: %v\n", err)
		}
	}()
	for cmd := range ch.commands {
		ch.pool.Process(context.Background(), func() error {
			switch cmd.commandType {
			case commandRegister:
				client := cmd.client
				ch.mu.Lock()
				ch.Clients[client.Id] = client
				ch.mu.Unlock()
				// 在线用户
				database.SetValue(fmt.Sprint(client.Id), "a", 0)
				// 将在线状态写入 MySQL
				if err := database.GetMysqlDb().Model(&modeluser.User{}).Where("id = ?", client.Id).Update("online", true).Error; err != nil {
					// 不阻塞主流程，记录或忽略错误
				}
			case commandUnregister:
				client := cmd.client
				ch.mu.Lock()
				existing, exists := ch.Clients[client.Id]
				// 客户端已注销，或已经用新连接重连：忽略这条过期的注销命令
				if !exists || (cmd.session != nil && !existing.isCurrentSession(cmd.session)) {
					ch.mu.Unlock()
					return nil
				}
				ch.mu.Unlock()
				roomId := client.RoomId
				ch.mu.Lock()
				room, ok := ch.Rooms[roomId]
				ch.mu.Unlock()
				if ok {
					var target *Client
					var winner clientRole
					if room.Current == client {
						target = room.Next
						// 当前玩家断开，对方获胜
						if client.Role == roleRed {
							winner = roleBlack
						} else if client.Role == roleBlack {
							winner = roleRed
						} else {
							winner = roleNone
						}
					} else {
						target = room.Current
						// 非当前玩家断开，当前玩家获胜
						if target != nil {
							if target.Role == roleRed {
								winner = roleRed
							} else if target.Role == roleBlack {
								winner = roleBlack
							} else {
								winner = roleNone
							}
						}
					}

					// 如果游戏正在进行中，发送游戏结束消息
					if target != nil && room.Current != nil && room.Next != nil {
						// 游戏已开始且正在进行
						ch.sendMessage(target, endMessage{
							BaseMessage: BaseMessage{Type: messageEnd},
							Winner:      winner,
						})
					} else if target != nil {
						// 游戏未开始，只告知对方连接断开
						ch.sendMessage(target, NormalMessage{
							BaseMessage: BaseMessage{Type: messageNormal},
							Message:     "对方已断开连接",
						})
					}
					room.clear()
					ch.mu.Lock()
					delete(ch.Rooms, roomId)
					// 如果房间原本只有一个人，那么删除房间
					for i, r := range ch.spareRooms {
						if r.Id == roomId {
							ch.spareRooms = slices.Delete(ch.spareRooms, i, i+1)
							break
						}
					}
					ch.mu.Unlock()
				}
				ch.mu.Lock()
				// 从 Clients 中移除
				if _, ok := ch.Clients[client.Id]; ok {
					// 更新在线状态为 false
					if err := database.GetMysqlDb().Model(&modeluser.User{}).Where("id = ?", client.Id).Update("online", false).Error; err != nil {
						// 忽略错误
					}
					delete(ch.Clients, client.Id)
					if cmd.session == nil || client.isCurrentSession(cmd.session) {
						client.closeSession()
					}
				}
				// 从匹配池中移除任何残留的该客户端引用，避免再次被匹配
				for i := len(ch.matchPool) - 1; i >= 0; i-- {
					if ch.matchPool[i].Id == client.Id {
						ch.matchPool = append(ch.matchPool[:i], ch.matchPool[i+1:]...)
					}
				}
				ch.mu.Unlock()
				database.DeleteValue(fmt.Sprint(client.Id))
				// 清理与该用户相关的挑战记录
				_ = service.NewFriendChallengeService().DeleteAllByUser(uint(client.Id))
			case commandMatch:
				client := cmd.client
				ch.mu.Lock()
				// 防止重复加入匹配池
				already := false
				for _, c := range ch.matchPool {
					if c.Id == client.Id {
						already = true
						break
					}
				}
				if !already {
					ch.matchPool = append(ch.matchPool, client)
				}
				fmt.Println(ch.matchPool)
				if len(ch.matchPool) < 2 {
					client.sendMessage(NormalMessage{
						BaseMessage: BaseMessage{Type: messageNormal},
						Message:     "正在匹配，请稍等",
					})
					ch.mu.Unlock()
					return nil
				}
				// 匹配成功，创建房间
				room := NewChessRoom()
				room.join(ch.matchPool[0])
				room.join(ch.matchPool[1])
				ch.matchPool = ch.matchPool[2:]
				ch.Rooms[room.Id] = room
				ch.mu.Unlock()
				// 发送消息给两个客户端，通知他们开始游戏
				go func() {
					ch.commands <- hubCommand{
						commandType: commandStart,
						client:      client,
					}
				}()
			case commandCancelMatch:
				// 【问题2修复】处理取消匹配命令
				client := cmd.client
				ch.mu.Lock()
				// 从匹配池中移除该客户端
				removed := false
				for i := len(ch.matchPool) - 1; i >= 0; i-- {
					if ch.matchPool[i].Id == client.Id {
						ch.matchPool = append(ch.matchPool[:i], ch.matchPool[i+1:]...)
						removed = true
						break
					}
				}
				ch.mu.Unlock()

				// 更新客户端状态为在线
				client.Status = userOnline

				// 发送取消成功消息
				if removed {
					client.sendMessage(NormalMessage{
						BaseMessage: BaseMessage{Type: messageNormal},
						Message:     "已成功取消匹配",
					})
				} else {
					client.sendMessage(NormalMessage{
						BaseMessage: BaseMessage{Type: messageNormal},
						Message:     "取消匹配失败：您不在匹配队列中",
					})
				}
			case commandMove:
				req := cmd.payload.(moveRequest)
				room := ch.Rooms[req.from.RoomId]
				if room == nil {
					req.from.sendMessage(NormalMessage{
						BaseMessage: BaseMessage{Type: messageNormal},
						Message:     "房间不存在",
					})
					return nil
				}

				if !room.isFull() {
					req.from.sendMessage(NormalMessage{
						BaseMessage: BaseMessage{Type: messageNormal},
						Message:     "游戏未开始",
					})
					return nil
				}

				if room.Current != req.from {
					// 如果不是当前玩家，则不允许移动
					req.from.sendMessage(NormalMessage{
						BaseMessage: BaseMessage{Type: messageNormal},
						Message:     "请等待对方移动",
					})
					return nil
				}

				target := room.Next

				target.sendMessage(req.move)

				// 将此次走棋记录追加到房间历史（按顺序保存 from, to）
				room.mu.Lock()
				room.History = append(room.History, req.move.From)
				room.History = append(room.History, req.move.To)
				room.mu.Unlock()

				// 交换当前玩家和下一个玩家
				room.exchange()
			case commandSendMessage:
				req := cmd.payload.(sendMessageRequest)
				err := req.target.sendMessage(req.message)
				if err != nil {
					return fmt.Errorf("发送消息失败: %v", err)
				}
			case commandStart:
				room := ch.Rooms[cmd.client.RoomId]
				if room == nil {
					cmd.client.RoomId = -1
					cmd.client.Status = userOnline
					cmd.client.sendMessage(NormalMessage{
						BaseMessage: BaseMessage{Type: messageNormal},
						Message:     "请进行匹配",
					})
					return nil
				}
				if !room.isFull() {
					cmd.client.sendMessage(NormalMessage{
						BaseMessage: BaseMessage{Type: messageNormal},
						Message:     "房间未满员，无法开始游戏",
					})
					return nil
				}

				// 获取用户信息
				var currentUser, nextUser modeluser.User
				database.GetMysqlDb().First(&currentUser, room.Current.Id)
				database.GetMysqlDb().First(&nextUser, room.Next.Id)

				room.Current.startPlay(roleRed)
				room.Next.startPlay(roleBlack)

				curOpponent := OpponentInfo{
					Name:       nextUser.Name,
					Avatar:     nextUser.Avatar,
					Exp:        nextUser.Exp,
					TotalGames: nextUser.TotalGames,
					WinRate:    nextUser.WinRate,
				}

				nextOpponent := OpponentInfo{
					Name:       currentUser.Name,
					Avatar:     currentUser.Avatar,
					Exp:        currentUser.Exp,
					TotalGames: currentUser.TotalGames,
					WinRate:    currentUser.WinRate,
				}

				cur := startMessage{BaseMessage: BaseMessage{Type: messageStart}, Role: "red", Opponent: curOpponent}
				next := startMessage{BaseMessage: BaseMessage{Type: messageStart}, Role: "black", Opponent: nextOpponent}
				room.Current.sendMessage(cur)
				room.Next.sendMessage(next)
				// 记录对局开始时间
				room.StartTime = time.Now()
				// 移除空余房间
				ch.mu.Lock()
				for i, r := range ch.spareRooms {
					if r.Id == room.Id {
						ch.spareRooms = slices.Delete(ch.spareRooms, i, i+1)
						break
					}
				}
				ch.mu.Unlock()
			case commandEnd:
				var winner clientRole

				room := ch.Rooms[cmd.client.RoomId]
				if room == nil {
					// 房间不存在：仍然尝试告知当前客户端比赛结束并返回胜者信息（避免显示“房间不存在”）
					if cmd.payload == nil {
						winner = cmd.client.Role
					} else {
						// payload 已经是客户端传来的 winner（clientRole），直接使用
						winner = cmd.payload.(clientRole)
					}
					endMsg := endMessage{
						BaseMessage: BaseMessage{Type: messageEnd},
						Winner:      winner,
					}
					cmd.client.sendMessage(endMsg)
					return nil
				}
				if cmd.payload == nil {
					winner = cmd.client.Role
				} else {
					// payload 已经是客户端传来的 winner（clientRole），直接使用
					winner = cmd.payload.(clientRole)
				}
				// 发送消息给两个客户端，通知他们结束游戏
				endMsg := endMessage{
					BaseMessage: BaseMessage{Type: messageEnd},
					Winner:      winner,
				}
				room.Current.sendMessage(endMsg)
				room.Next.sendMessage(endMsg)
				// 保存对局记录到数据库（在清理房间前保存），按实际赢家记录
				saveGameRecord(room, winner)
				room.clear()
				delete(ch.Rooms, cmd.client.RoomId)
			case commandHeartbeat:
				// 更新客户端的最后一次心跳时间
				client := cmd.client
				client.LastPong = time.Now()

			case commandDisconnect:
				// 当检测到连接断开时，设置一个定时器等待客户端重连，超时后再真正注销
				client := cmd.client
				ch.mu.Lock()
				existing, exists := ch.Clients[client.Id]
				if !exists {
					ch.mu.Unlock()
					return nil
				}
				// 旧连接迟到的断线命令：客户端已经用新连接重连，直接忽略
				if cmd.session != nil && !existing.isCurrentSession(cmd.session) {
					ch.mu.Unlock()
					return nil
				}
				// 如果已有定时器则先停止
				if t, ok := ch.disconnectTimers[client.Id]; ok {
					t.Stop()
				}
				// 如果该玩家在匹配池中，立即移除，避免在短暂断线时被匹配
				for i := len(ch.matchPool) - 1; i >= 0; i-- {
					if ch.matchPool[i].Id == existing.Id {
						ch.matchPool = append(ch.matchPool[:i], ch.matchPool[i+1:]...)
					}
				}
				// 通知对手：对方断线，正在等待重连
				room := ch.Rooms[client.RoomId]
				if room != nil {
					var target *Client
					if room.Current == client {
						target = room.Next
					} else {
						target = room.Current
					}
					if target != nil {
						ch.sendMessage(target, NormalMessage{BaseMessage: BaseMessage{Type: messageNormal}, Message: "对方连接中断，正在等待重连"})
					}
				}

				// 启动定时器，宽限期到达则根据当时状态决定处理方式
				var timer *time.Timer
				timer = time.AfterFunc(ReconnectGrace, func() {
					ch.mu.Lock()
					// 定时器已被重连或新的断线取代
					if ch.disconnectTimers[client.Id] != timer {
						ch.mu.Unlock()
						return
					}
					delete(ch.disconnectTimers, client.Id)

					currentClient, exists := ch.Clients[client.Id]
					if !exists {
						ch.mu.Unlock()
						return // 玩家已被清理
					}
					// 会话已更换说明已经重连成功
					if cmd.session != nil && !currentClient.isCurrentSession(cmd.session) {
						ch.mu.Unlock()
						return
					}
					status := currentClient.Status
					role := currentClient.Role
					ch.mu.Unlock()

					// 若玩家仍在游戏中，则判对手胜
					if status == userPlaying {
						var winner clientRole
						if role == roleRed {
							winner = roleBlack
						} else if role == roleBlack {
							winner = roleRed
						} else {
							winner = roleNone
						}
						ch.commands <- hubCommand{
							commandType: commandEnd,
							client:      currentClient,
							payload:     winner,
						}
					} else {
						// 若玩家不在游戏中（已离开或空闲），则直接注销
						ch.commands <- hubCommand{
							commandType: commandUnregister,
							client:      currentClient,
							session:     cmd.session,
						}
					}
				})
				ch.disconnectTimers[client.Id] = timer
				ch.mu.Unlock()
			case commandJoin:
				joinMsg := cmd.payload.(joinMessage)
				ch.mu.Lock()
				room := ch.Rooms[joinMsg.RoomId]
				if room == nil {
					ch.sendMessage(cmd.client, NormalMessage{
						BaseMessage: BaseMessage{Type: messageNormal},
						Message:     "房间不存在",
					})
					ch.mu.Unlock()
					return nil
				}
				err := room.join(cmd.client)
				if err != nil {
					cmd.client.sendMessage(NormalMessage{
						BaseMessage: BaseMessage{Type: messageNormal},
						Message:     err.Error(),
					})
					ch.mu.Unlock()
					return nil
				}
				ch.mu.Unlock()
				// 发送消息给两个客户端，通知他们开始游戏
				go func() {
					ch.commands <- hubCommand{
						commandType: commandStart,
						client:      cmd.client,
					}
				}()
			case commandCreate:
				// 创建房间
				client := cmd.client
				r := NewChessRoom()
				r.join(client)
				ch.Rooms[r.Id] = r
				roomInfo := room.RoomInfo{
					Id: client.RoomId,
					Current: dtouser.UserInfo{
						ID: uint(client.Id),
					},
				}
				ch.mu.Lock()
				ch.spareRooms = append(ch.spareRooms, roomInfo)
				ch.mu.Unlock()
				// 发送消息给客户端，通知他们创建房间成功
				ch.sendMessage(client, NormalMessage{
					BaseMessage: BaseMessage{Type: messageCreate},
				})
				return nil
			case commandFriendChallengeInvite:
				// payload: map[string]any{"receiverId":uint, "relationId":uint}
				p := cmd.payload.(map[string]any)
				receiverId := int(p["receiverId"].(uint))
				relationId := p["relationId"].(uint)
				// 创建房间并标记为好友对战
				r := NewChessRoom()
				r.GameType = 2
				r.join(cmd.client)
				ch.Rooms[r.Id] = r
				// 插入挑战记录（带房间ID）
				fcSvc := service.NewFriendChallengeService()
				rec, _ := fcSvc.Create(relationId, uint(cmd.client.Id), uint(receiverId), r.Id)
				// 获取发送者名称
				var senderName string
				{
					var u modeluser.User
					database.GetMysqlDb().First(&u, cmd.client.Id)
					senderName = u.Name
				}
				// 发送邀请给接收方
				_ = ch.SendToUser(receiverId, &FriendChallengeMessage{
					BaseMessage: BaseMessage{Type: messageFriendChallengeInvite},
					ChallengeId: rec.ID,
					RelationId:  relationId,
					SenderId:    uint(cmd.client.Id),
					ReceiverId:  uint(receiverId),
					SenderName:  senderName,
					RoomId:      r.Id,
				})
				// 给发送方一个回执
				ch.sendMessage(cmd.client, &FriendChallengeMessage{
					BaseMessage: BaseMessage{Type: messageFriendChallengeCreated},
					ChallengeId: rec.ID,
					RelationId:  relationId,
					SenderId:    uint(cmd.client.Id),
					ReceiverId:  uint(receiverId),
					RoomId:      r.Id,
				})
				// 自动保存一条社交聊天消息
				chatSvc := service.NewChatService()
				if msg, err := chatSvc.SaveMessage(relationId, uint(cmd.client.Id), uint(receiverId), "我们一起来下棋吧"); err == nil {
					// 推送给接收方
					_ = ch.SendToUser(receiverId, &ChatMessage{
						BaseMessage: BaseMessage{Type: messageChatMessage},
						Content:     msg.Content,
						Sender:      senderName,
						RelationId:  relationId,
						SenderId:    uint(cmd.client.Id),
						MessageId:   msg.ID,
						CreatedAt:   msg.CreatedAt.Unix(),
					})
					// 同时回显给发送方，使其聊天窗口即时更新
					ch.sendMessage(cmd.client, &ChatMessage{
						BaseMessage: BaseMessage{Type: messageChatMessage},
						Content:     msg.Content,
						Sender:      senderName,
						RelationId:  relationId,
						SenderId:    uint(cmd.client.Id),
						MessageId:   msg.ID,
						CreatedAt:   msg.CreatedAt.Unix(),
					})
				}
				return nil
			case commandFriendChallengeCancel:
				p := cmd.payload.(map[string]any)
				challengeId := p["challengeId"].(uint)
				receiverId := int(p["receiverId"].(uint))
				service.NewFriendChallengeService().DeleteByID(challengeId)
				_ = ch.SendToUser(receiverId, &FriendChallengeMessage{BaseMessage: BaseMessage{Type: messageFriendChallengeCancel}, ChallengeId: challengeId, SenderId: uint(cmd.client.Id)})
				// 清理房间（若仍然只有发送方在房间中）
				ch.mu.Lock()
				room := ch.Rooms[cmd.client.RoomId]
				if room != nil && (room.Next == nil || room.Current == nil) {
					room.clear()
					delete(ch.Rooms, cmd.client.RoomId)
				}
				ch.mu.Unlock()
				return nil
			case commandFriendChallengeAccept:
				p := cmd.payload.(map[string]any)
				challengeId := p["challengeId"].(uint)
				senderId := int(p["senderId"].(uint))
				roomId := int(p["roomId"].(int))
				// 校验对方仍在线且挑战存在
				ch.mu.Lock()
				_, ok := ch.Clients[senderId]
				ch.mu.Unlock()
				exists, _ := service.NewFriendChallengeService().Exists(challengeId)
				if !ok || !exists {
					ch.sendMessage(cmd.client, NormalMessage{BaseMessage: BaseMessage{Type: messageNormal}, Message: "对方已离开或邀请已撤销"})
					return nil
				}
				// 删除挑战记录
				_ = service.NewFriendChallengeService().DeleteByID(challengeId)
				// 通知发送方：已接受
				_ = ch.SendToUser(senderId, &FriendChallengeMessage{BaseMessage: BaseMessage{Type: messageFriendChallengeAccept}, ChallengeId: challengeId, ReceiverId: uint(cmd.client.Id)})
				// 让接收方加入房间（通过内部命令）
				ch.commands <- hubCommand{commandType: commandJoin, client: cmd.client, payload: joinMessage{BaseMessage: BaseMessage{Type: messageJoin}, RoomId: roomId}}
				return nil
			case commandFriendChallengeReject:
				p := cmd.payload.(map[string]any)
				challengeId := p["challengeId"].(uint)
				senderId := int(p["senderId"].(uint))
				_ = service.NewFriendChallengeService().DeleteByID(challengeId)
				_ = ch.SendToUser(senderId, &FriendChallengeMessage{BaseMessage: BaseMessage{Type: messageFriendChallengeReject}, ChallengeId: challengeId, ReceiverId: uint(cmd.client.Id)})
				// 给发送方一条社交消息：不好意思，我们下次再战吧
				var relationId uint
				// 尝试根据 sender/receiver 的好友关系推断 relationId（简单查 friend 表，两方向）
				db := database.GetMysqlDb()
				db.Raw("SELECT id FROM friend WHERE (user_id=? AND friend_id=?) OR (user_id=? AND friend_id=?) LIMIT 1", senderId, cmd.client.Id, cmd.client.Id, senderId).Scan(&relationId)
				if relationId > 0 {
					chatSvc := service.NewChatService()
					if msg, err := chatSvc.SaveMessage(relationId, uint(cmd.client.Id), uint(senderId), "不好意思，我们下次再战吧"); err == nil {
						var senderName string
						{
							var u modeluser.User
							db.First(&u, cmd.client.Id)
							senderName = u.Name
						}
						// 推送给原邀请方
						_ = ch.SendToUser(senderId, &ChatMessage{BaseMessage: BaseMessage{Type: messageChatMessage}, Content: msg.Content, Sender: senderName, RelationId: relationId, SenderId: uint(cmd.client.Id), MessageId: msg.ID, CreatedAt: msg.CreatedAt.Unix()})
						// 同时回显给拒绝方（本客户端）
						ch.sendMessage(cmd.client, &ChatMessage{BaseMessage: BaseMessage{Type: messageChatMessage}, Content: msg.Content, Sender: senderName, RelationId: relationId, SenderId: uint(cmd.client.Id), MessageId: msg.ID, CreatedAt: msg.CreatedAt.Unix()})
					}
				}
				return nil
			// 新增：处理悔棋请求命令
			case commandRegretRequest:
				payload := cmd.payload.(regretRequestPayload)
				client := payload.from
				ch.handleRegretRequest(client)

			// 新增：处理悔棋响应命令
			case commandRegretResponse:
				payload := cmd.payload.(regretResponsePayload)
				client := payload.from
				ch.handleRegretResponse(client, payload.accepted)

			case commandDrawRequest:
				payload := cmd.payload.(drawRequestPayload)
				client := payload.from
				ch.handleDrawRequest(client)

			case commandDrawResponse:
				payload := cmd.payload.(drawResponsePayload)
				client := payload.from
				ch.handleDrawResponse(client, payload.accepted)
			case commandChatMessage:
				client := cmd.client
				chatMsg := cmd.payload.(*ChatMessage)
				room := ch.Rooms[client.RoomId]
				if room == nil {
					client.sendMessage(NormalMessage{
						BaseMessage: BaseMessage{Type: messageError},
						Message:     "房间不存在",
					})
					return nil
				}
				// 获取对手
				target := room.Next
				if client == room.Next {
					target = room.Current
				}
				if target != nil {
					target.sendMessage(chatMsg)
				}
			}
			return nil
		})
	}
}

func (ch *ChessHub) HandleConnection(c *gin.Context) {
	userId, exists := c.Get("userId")
	if !exists {
		dto.ErrorResponse(c, dto.WithMessage("用户未登录"))
		return
	}

	id, ok := userId.(int)
	if !ok {
		dto.ErrorResponse(c, dto.WithMessage("用户ID转换失败"))
		return
	}

	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		dto.ErrorResponse(c, dto.WithMessage("websocket upgrade error"))
		return
	}
	defer conn.Close()

	// 从数据库获取用户信息
	var user modeluser.User
	if err := database.GetMysqlDb().First(&user, id).Error; err != nil {
		dto.ErrorResponse(c, dto.WithMessage("获取用户信息失败"))
		return
	}

	// 检查是否已有客户端实例（短时重连）
	var client *Client
	var session *connSession
	ch.mu.Lock()
	existing, exists := ch.Clients[id]
	if exists {
		// 若存在断线定时器，取消它（客户端正在重连）
		if t, ok := ch.disconnectTimers[id]; ok {
			t.Stop()
			delete(ch.disconnectTimers, id)
		}
		// 复用现有客户端结构，仅替换连接。
		// attach 会关闭旧连接，旧连接的读协程随后发出的断线命令会被识别为过期命令。
		existing.LastPong = time.Now()
		existing.Username = user.Name
		client = existing
		session = client.attach(conn)

		// 更新在线状态为 true（重连成功）
		if err := database.GetMysqlDb().Model(&modeluser.User{}).Where("id = ?", id).Update("online", true).Error; err != nil {
			// 忽略错误
		}

		// 关键：检查房间是否还存在
		// 若房间已被清理（定时器到期导致的结果），则重置玩家状态为"在线"
		_, roomExists := ch.Rooms[client.RoomId]
		if !roomExists || client.RoomId == -1 {
			// 房间已不存在或玩家未在房间中，重置状态以允许重新匹配
			existing.Status = userOnline
			existing.RoomId = -1
			existing.Role = roleNone
		}
		ch.mu.Unlock()

		// 新连接的唯一写协程
		go client.writePump(session)

		// 通知客户端重连成功
		client.sendMessage(NormalMessage{BaseMessage: BaseMessage{Type: messageNormal}, Message: "重连成功"})

		// 如果房间已被清理（例如对局已结束），发送同步消息以清理客户端的本地对局状态
		if !roomExists || client.RoomId == -1 {
			client.sendMessage(SyncMessage{BaseMessage: BaseMessage{Type: messageSync}, History: []Position{}, Role: "", CurrentTurn: ""})
		}

		// 若房间仍存在且玩家在其中，发送房间当前状态（同步棋步、角色与当前轮次）
		if roomExists && client.RoomId != -1 {
			ch.mu.Lock()
			room := ch.Rooms[client.RoomId]
			if room != nil {
				history := make([]Position, len(room.History))
				copy(history, room.History)
				var roleStr string
				if client.Role == roleRed {
					roleStr = "red"
				} else if client.Role == roleBlack {
					roleStr = "black"
				}
				var currentTurn string
				if room.Current != nil {
					if room.Current.Role == roleRed {
						currentTurn = "red"
					} else if room.Current.Role == roleBlack {
						currentTurn = "black"
					}
				}
				ch.mu.Unlock()
				client.sendMessage(SyncMessage{BaseMessage: BaseMessage{Type: messageSync}, History: history, Role: roleStr, CurrentTurn: currentTurn})
			} else {
				ch.mu.Unlock()
			}
		}
	} else {
		ch.mu.Unlock()
		client = NewClient(id, user.Name)
		session = client.attach(conn)
		go client.writePump(session)
		ch.commands <- hubCommand{
			commandType: commandRegister,
			client:      client,
			session:     session,
		}
	}

	conn.SetReadLimit(1024 * 1024)
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(HeartbeatTimeout))
		client.LastPong = time.Now()
		return nil
	})
	conn.SetCloseHandler(func(code int, text string) error {
		fmt.Printf("WebSocket connection closed with code %d: %s\n", code, text)
		return nil
	})

	conn.SetReadDeadline(time.Now().Add(HeartbeatTimeout))

	// 心跳 ping 已由 writePump 负责，保证同一连接只有一个写者。
	// 断开时不立即注销，而是进入断线等待流程，使用 commandDisconnect 启动定时器
	defer func() {
		ch.commands <- hubCommand{
			commandType: commandDisconnect,
			client:      client,
			session:     session,
		}
	}()

	ch.sendMessage(client, NormalMessage{
		BaseMessage: BaseMessage{Type: messageNormal},
		Message:     "连接成功",
	})

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			fmt.Printf("读取消息失败: %v\n", err)
			break
		}

		err = ch.handleMessage(client, message)
		if err != nil {
			fmt.Printf("处理消息失败: %v\n", err)
			return
		}
	}
	fmt.Println("客户端断开连接")
}

func (ch *ChessHub) GetSpareRooms(c *gin.Context) {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	c.Set("rooms", ch.spareRooms)
	c.Next()
}

func (ch *ChessHub) handleMessage(client *Client, rawMessage []byte) error {
	var base BaseMessage
	err := json.Unmarshal(rawMessage, &base)
	if err != nil {
		return fmt.Errorf("解析消息失败: %v", err)
	}

	switch base.Type {
	case messageMatch:
		switch client.Status {
		case userOnline:
			client.Status = userMatching
			ch.commands <- hubCommand{
				commandType: commandMatch,
				client:      client,
			}
		case userMatching:
			msg := NormalMessage{
				BaseMessage: BaseMessage{Type: messageNormal},
				Message:     "您已在匹配队列中，请耐心等待",
			}
			ch.sendMessage(client, msg)
		case userPlaying:
			msg := NormalMessage{
				BaseMessage: BaseMessage{Type: messageNormal},
				Message:     "您已在游戏中",
			}
			ch.sendMessage(client, msg)
		}
	case messageCancelMatch:
		// 【问题2修复】处理取消匹配消息
		if client.Status == userMatching {
			ch.commands <- hubCommand{
				commandType: commandCancelMatch,
				client:      client,
			}
		} else {
			msg := NormalMessage{
				BaseMessage: BaseMessage{Type: messageNormal},
				Message:     "您当前不在匹配状态",
			}
			ch.sendMessage(client, msg)
		}
	case messageMove:
		if client.Status == userPlaying {
			var moveMsg MoveMessage
			err := json.Unmarshal(rawMessage, &moveMsg)
			if err != nil {
				fmt.Printf("解析移动消息失败: %v\n", err)
				return err
			}

			ch.commands <- hubCommand{
				commandType: commandMove,
				client:      client,
				payload: moveRequest{
					from: client,
					move: moveMsg,
				},
			}
		} else {
			return fmt.Errorf("玩家不在游戏中")
		}
	case messageEnd:
		if client.Status == userPlaying {
			// 尝试解析消息体中的 winner 字段（可选）并作为 payload 传递到命令队列
			var em endMessage
			if err := json.Unmarshal(rawMessage, &em); err == nil {
				ch.commands <- hubCommand{
					commandType: commandEnd,
					client:      client,
					payload:     em.Winner,
				}
			} else {
				ch.commands <- hubCommand{
					commandType: commandEnd,
					client:      client,
				}
			}
		}
	case messageJoin:
		// 用户加入房间
		if client.Status == userPlaying {
			// 如果用户已经在游戏中，则不允许加入房间
			msg := NormalMessage{
				BaseMessage: BaseMessage{Type: messageNormal},
				Message:     "您已在游戏中",
			}
			ch.sendMessage(client, msg)
			return nil
		}
		var joinMsg joinMessage
		err := json.Unmarshal(rawMessage, &joinMsg)
		if err != nil {
			fmt.Printf("解析加入房间消息失败: %v\n", err)
			return nil
		}
		ch.commands <- hubCommand{
			commandType: commandJoin,
			client:      client,
			payload:     joinMsg,
		}
	case messageCreate:
		// 用户创建房间
		if client.Status == userPlaying {
			// 如果用户已经在游戏中，则不允许创建房间
			msg := NormalMessage{
				BaseMessage: BaseMessage{Type: messageNormal},
				Message:     "您已在游戏中",
			}
			ch.sendMessage(client, msg)
			return nil
		}
		ch.commands <- hubCommand{
			commandType: commandCreate,
			client:      client,
		}
	case messageGiveUp:
		if client.Status == userPlaying {
			// 将认输请求转换为结束命令，payload 传递为对手角色（认输方的对手为胜者）
			var winner clientRole
			if client.Role == roleRed {
				winner = roleBlack
			} else if client.Role == roleBlack {
				winner = roleRed
			} else {
				winner = roleNone
			}
			ch.commands <- hubCommand{
				commandType: commandEnd,
				client:      client,
				payload:     winner,
			}
		}
	// 新增：处理悔棋请求
	case messageRegretRequest:
		if client.Status != userPlaying || client.RoomId == -1 {
			return client.sendMessage(NormalMessage{
				BaseMessage: BaseMessage{Type: messageError},
				Message:     "不在游戏中，无法请求悔棋",
			})
		}
		// 发送内部命令到命令队列
		ch.commands <- hubCommand{
			commandType: commandRegretRequest,
			client:      client,
			payload: regretRequestPayload{
				from: client,
			},
		}

	// 新增：处理前端悔棋响应消息，转为内部命令
	case messageRegretResponse:
		if client.Status != userPlaying || client.RoomId == -1 {
			return client.sendMessage(NormalMessage{
				BaseMessage: BaseMessage{Type: messageError},
				Message:     "不在游戏中，无法响应悔棋",
			})
		}
		var resp RegretResponseMessage
		if err := json.Unmarshal(rawMessage, &resp); err != nil {
			return fmt.Errorf("解析悔棋响应失败: %v", err)
		}
		// 发送内部命令到命令队列
		ch.commands <- hubCommand{
			commandType: commandRegretResponse,
			client:      client,
			payload: regretResponsePayload{
				from:     client,
				accepted: resp.Accepted,
			},
		}
	case messageChatMessage:
		if client.Status != userPlaying || client.RoomId == -1 {
			return client.sendMessage(NormalMessage{
				BaseMessage: BaseMessage{Type: messageError},
				Message:     "不在游戏中，无法发送消息",
			})
		}
		var chatMsg ChatMessage
		if err := json.Unmarshal(rawMessage, &chatMsg); err != nil {
			return fmt.Errorf("解析聊天消息失败: %v", err)
		}

		ch.commands <- hubCommand{
			commandType: commandChatMessage,
			client:      client,
			payload: &ChatMessage{
				BaseMessage: BaseMessage{Type: messageChatMessage},
				Content:     chatMsg.Content,
				Sender:      client.Username,
				SenderId:    uint(client.Id),
				CreatedAt:   time.Now().Unix(),
			},
		}

	case messageFriendRequest:
		// 解析请求并保存到数据库
		var fr FriendRequestMessage
		if err := json.Unmarshal(rawMessage, &fr); err != nil {
			return fmt.Errorf("解析好友申请失败: %v", err)
		}
		// 创建数据库记录
		frSvc := service.NewFriendRequestService()
		// Sender should be client.Id; receiver from payload
		created, err := frSvc.Create(uint(client.Id), fr.ReceiverId, fr.Content)
		if err != nil {
			client.sendMessage(NormalMessage{BaseMessage: BaseMessage{Type: messageError}, Message: "发送好友申请失败"})
			return nil
		}
		// 将申请推送给接收者（如果在线）
		push := FriendRequestMessage{
			BaseMessage: BaseMessage{Type: messageFriendRequest},
			RequestId:   created.ID,
			SenderId:    uint(client.Id),
			ReceiverId:  fr.ReceiverId,
			Content:     fr.Content,
			CreatedAt:   created.CreatedAt.Unix(),
			SenderName:  client.Username,
		}
		_ = ch.SendToUser(int(fr.ReceiverId), push)
		// 也给发送方一个确认
		client.sendMessage(NormalMessage{BaseMessage: BaseMessage{Type: messageNormal}, Message: "好友申请已发送"})

	case messageDrawRequest:
		if client.Status != userPlaying || client.RoomId == -1 {
			return client.sendMessage(NormalMessage{
				BaseMessage: BaseMessage{Type: messageError},
				Message:     "不在游戏中，无法请求和棋",
			})
		}
		ch.commands <- hubCommand{
			commandType: commandDrawRequest,
			client:      client,
			payload:     drawRequestPayload{from: client},
		}

	case messageDrawResponse:
		if client.Status != userPlaying || client.RoomId == -1 {
			return client.sendMessage(NormalMessage{
				BaseMessage: BaseMessage{Type: messageError},
				Message:     "不在游戏中，无法响应和棋",
			})
		}
		var resp DrawResponseMessage
		if err := json.Unmarshal(rawMessage, &resp); err != nil {
			return fmt.Errorf("解析和棋响应失败: %v", err)
		}
		ch.commands <- hubCommand{
			commandType: commandDrawResponse,
			client:      client,
			payload: drawResponsePayload{
				from:     client,
				accepted: resp.Accepted,
			},
		}
	case messageFriendChallengeInvite:
		// 期待前端发送 { receiverId, relationId }
		var m FriendChallengeMessage
		if err := json.Unmarshal(rawMessage, &m); err != nil {
			return fmt.Errorf("解析挑战邀请失败: %v", err)
		}
		// 对方不在线直接提示（前端也会判断，但这里兜底）
		ch.mu.Lock()
		_, ok := ch.Clients[int(m.ReceiverId)]
		ch.mu.Unlock()
		if !ok {
			return client.sendMessage(NormalMessage{BaseMessage: BaseMessage{Type: messageNormal}, Message: "对方不在线，需等待对方在线才可对战"})
		}
		ch.commands <- hubCommand{commandType: commandFriendChallengeInvite, client: client, payload: map[string]any{"receiverId": m.ReceiverId, "relationId": m.RelationId}}
	case messageFriendChallengeCancel:
		var m FriendChallengeMessage
		if err := json.Unmarshal(rawMessage, &m); err != nil {
			return fmt.Errorf("解析挑战撤销失败: %v", err)
		}
		ch.commands <- hubCommand{commandType: commandFriendChallengeCancel, client: client, payload: map[string]any{"challengeId": m.ChallengeId, "receiverId": m.ReceiverId}}
	case messageFriendChallengeAccept:
		var m FriendChallengeMessage
		if err := json.Unmarshal(rawMessage, &m); err != nil {
			return fmt.Errorf("解析挑战接受失败: %v", err)
		}
		ch.commands <- hubCommand{commandType: commandFriendChallengeAccept, client: client, payload: map[string]any{"challengeId": m.ChallengeId, "senderId": m.SenderId, "roomId": m.RoomId}}
	case messageFriendChallengeReject:
		var m FriendChallengeMessage
		if err := json.Unmarshal(rawMessage, &m); err != nil {
			return fmt.Errorf("解析挑战拒绝失败: %v", err)
		}
		ch.commands <- hubCommand{commandType: commandFriendChallengeReject, client: client, payload: map[string]any{"challengeId": m.ChallengeId, "senderId": m.SenderId}}
	}
	return nil
}
