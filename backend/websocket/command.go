package websocket

type CommendType int

const (
	commandRegister       CommendType = iota + 1 // 注册
	commandUnregister                            // 注销
	commandDisconnect                            // 断线：短时等待重连
	commandMatch                                 // 匹配
	commandCancelMatch                           // 取消匹配
	commandMove                                  // 移动
	commandSendMessage                           // 发送消息
	commandStart                                 // 开始游戏
	commandEnd                                   // 结束游戏
	commandJoin                                  // 加入房间
	commandCreate                                // 创建房间
	commandHeartbeat                             // 心跳
	commandRegretRequest  CommendType = 14       // 悔棋请求命令
	commandRegretResponse CommendType = 15       // 悔棋响应命令
	commandChatMessage    CommendType = 16       // 聊天消息命令
	commandDrawRequest    CommendType = 17       // 和棋请求命令
	commandDrawResponse   CommendType = 18       // 和棋响应命令
	// 好友挑战相关命令
	commandFriendChallengeInvite CommendType = 19
	commandFriendChallengeCancel CommendType = 20
	commandFriendChallengeAccept CommendType = 21
	commandFriendChallengeReject CommendType = 22
)

type moveRequest struct {
	from *Client
	move MoveMessage
}

type sendMessageRequest struct {
	target  *Client
	message any
}

type hubCommand struct {
	commandType CommendType
	client      *Client
	payload     any
	// session 用于识别命令属于哪一次连接，
	// 重连后旧连接产生的延迟命令（如断线）会被忽略。
	session *connSession
}

// 新增：悔棋请求 payload 结构（用于在命令中传递数据）
type regretRequestPayload struct {
	from *Client // 发起悔棋的客户端
}

// 新增：悔棋响应 payload 结构
type regretResponsePayload struct {
	from     *Client // 响应悔棋的客户端
	accepted bool    // 是否同意悔棋
}

// 和棋请求 payload
type drawRequestPayload struct {
	from *Client
}

// 和棋响应 payload
type drawResponsePayload struct {
	from     *Client
	accepted bool
}
