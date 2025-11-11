package msgzzk

import (
	crand "crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"golang.org/x/net/websocket"
)

// -----------------------------------
// - STRUCTS
// -----------------------------------

type ChannelLiveStatusResponse struct {
	Code    int          `json:"code"`
	Message *string      `json:"message"`
	Content *LiveContent `json:"content"`
}

type LiveContent struct {
	ChatChannelId string `json:"chatChannelId"`
}

type EventType string

const (
	EventConnect  EventType = "connect"
	EventChat     EventType = "chat"
	EventDonation EventType = "donation"
	EventError    EventType = "error"
	EventLog      EventType = "log"
)

type MsgzzkEventHandler func(event EventType, payload interface{})

type ChatMessage struct {
	Type      string                 `json:"type"`
	Content   string                 `json:"content"`
	Nickname  string                 `json:"nickname"`
	UserID    string                 `json:"userId"`
	Timestamp int64                  `json:"timestamp"`
	Profile   map[string]interface{} `json:"profile"`
	Extras    map[string]interface{} `json:"extras"`
	Raw       map[string]interface{} `json:"raw"`
}

type MsgzzkClient struct {
	ChannelID string
	CID       string
	AccTkn    string
	TID       int
	WS        *websocket.Conn
	Quit      chan struct{}

	mu       sync.Mutex
	handlers map[EventType][]MsgzzkEventHandler
	eventCh  chan struct {
		Type    EventType
		Payload interface{}
	}
}

// -----------------------------------
// - FUNCTIONS
// -----------------------------------

func NewMsgzzkClient(channelId string) *MsgzzkClient {
	return &MsgzzkClient{
		ChannelID: channelId,
		TID:       1,
		Quit:      make(chan struct{}),
		handlers:  make(map[EventType][]MsgzzkEventHandler),
		eventCh: make(chan struct {
			Type    EventType
			Payload interface{}
		}, 50),
	}
}

func (c *MsgzzkClient) On(event EventType, handler MsgzzkEventHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handlers[event] = append(c.handlers[event], handler)
}

func (c *MsgzzkClient) emit(event EventType, payload interface{}) {
	select {
	case c.eventCh <- struct {
		Type    EventType
		Payload interface{}
	}{event, payload}:
	default:
	}
}

func (c *MsgzzkClient) dispatchLoop() {
	for {
		select {
		case ev := <-c.eventCh:
			c.mu.Lock()
			handlers := c.handlers[ev.Type]
			c.mu.Unlock()
			for _, h := range handlers {
				go h(ev.Type, ev.Payload)
			}
		case <-c.Quit:
			return
		}
	}
}

func randomDeviceID() string {
	b := make([]byte, 16)
	if _, err := crand.Read(b); err != nil {
		log.Println("failed to generate deviceid:", err)
		return "00000000-0000-0000-0000-000000000000"
	}
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func (c *MsgzzkClient) FetchChatInfo() error {
	url := fmt.Sprintf("https://api.chzzk.naver.com/service/v3.2/channels/%s/live-detail", c.ChannelID)
	req, _ := http.NewRequest("GET", url, nil)

	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Accept-Language", "ko,en;q=0.9,en-US;q=0.8")
	req.Header.Set("Cache-Control", "no-cache")
	req.Header.Set("Pragma", "no-cache")
	req.Header.Set("Origin", "https://chzzk.naver.com")
	req.Header.Set("Referer", fmt.Sprintf("https://chzzk.naver.com/live/%s", c.ChannelID))
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "+
		"AppleWebKit/537.36 (KHTML, like Gecko) "+
		"Chrome/142.0.0.0 Safari/537.36")
	req.Header.Set("Front-Client-Platform-Type", "PC")
	req.Header.Set("Front-Client-Product-Type", "web")
	req.Header.Set("Deviceid", randomDeviceID())

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	var info ChannelLiveStatusResponse
	if err := json.Unmarshal(body, &info); err != nil {
		return err
	}

	if info.Code != 200 || info.Content == nil {
		return fmt.Errorf("invalid response or channel not live")
	}

	c.CID = info.Content.ChatChannelId
	c.AccTkn = ""
	return nil
}

func pickServer() string {
	servers := []string{
		"kr-ss1.chat.naver.com",
		"kr-ss2.chat.naver.com",
		"kr-ss3.chat.naver.com",
		"kr-ss4.chat.naver.com",
		"kr-ss5.chat.naver.com",
	}

	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	return servers[r.Intn(len(servers))]
}

func (c *MsgzzkClient) Connect() error {
	go c.dispatchLoop()

	if err := c.FetchChatInfo(); err != nil {
		return err
	}

	server := pickServer()
	url := fmt.Sprintf("wss://%s/chat", server)
	origin := "https://chzzk.naver.com"

	ws, err := websocket.Dial(url, "", origin)
	if err != nil {
		return err
	}
	c.WS = ws
	c.emit(EventLog, fmt.Sprintf("connected to %s", url))
	c.emit(EventConnect, nil)

	go c.listenLoop()
	go c.heartbeatLoop()
	c.sendAuth()
	return nil
}

func (c *MsgzzkClient) sendAuth() {
	authBody := map[string]interface{}{
		"uid":      nil,
		"devType":  2001,
		"accTkn":   c.AccTkn,
		"auth":     "READ",
		"devName":  "Go Client",
		"libVer":   "1.0.0",
		"osVer":    "Windows/10",
		"locale":   "ko-KR",
		"timezone": "Asia/Seoul",
	}
	msg := map[string]interface{}{
		"ver":   "3",
		"cmd":   100,
		"svcid": "game",
		"cid":   c.CID,
		"tid":   c.TID,
		"bdy":   authBody,
	}
	c.TID++
	data, _ := json.Marshal(msg)
	websocket.Message.Send(c.WS, string(data))
	c.emit(EventLog, "auth message sent")
}

func (c *MsgzzkClient) heartbeatLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			ping := map[string]interface{}{"ver": "3", "cmd": 10000}
			websocket.JSON.Send(c.WS, ping)
			c.emit(EventLog, "ping sent (cmd 10000)")
		case <-c.Quit:
			return
		}
	}
}

func (c *MsgzzkClient) listenLoop() {
	for {
		var msg string
		if err := websocket.Message.Receive(c.WS, &msg); err != nil {
			c.emit(EventError, err)
			close(c.Quit)
			return
		}
		go c.handleMessage(msg)
	}
}

func (c *MsgzzkClient) handleMessage(raw string) {
	var base map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &base); err != nil {
		c.emit(EventError, fmt.Errorf("json parse error: %v", err))
		return
	}
	cmd, _ := base["cmd"].(float64)

	switch int(cmd) {
	case 10100:
		c.emit(EventLog, "auth confirmed, start heartbeat")
	case 10010:
		c.sendPong()
	case 93101:
		c.handleChatMessage(base, EventChat)
	case 93102:
		c.handleChatMessage(base, EventDonation)
	default:
		// OTHERS
		// MAYBE BAN MESSAGES
		rawPreview := raw
		if len(rawPreview) > 300 {
			rawPreview = rawPreview[:300] + "..."
		}
		c.emit(EventLog, fmt.Sprintf("[Unhandled CMD %v] %s", cmd, rawPreview))
	}
}

func (c *MsgzzkClient) handleChatMessage(base map[string]interface{}, et EventType) {
	body, ok := base["bdy"]
	if !ok {
		return
	}
	list, ok := body.([]interface{})
	if !ok {
		return
	}

	for _, item := range list {
		m, _ := item.(map[string]interface{})
		var profile, extras map[string]interface{}
		json.Unmarshal([]byte(fmt.Sprint(m["profile"])), &profile)
		json.Unmarshal([]byte(fmt.Sprint(m["extras"])), &extras)

		nickname := "Unknown"
		if n, ok := profile["nickname"]; ok && n != nil && fmt.Sprint(n) != "" {
			nickname = fmt.Sprint(n)
		}

		msg := ChatMessage{
			Type:      string(et),
			Content:   fmt.Sprint(m["msg"]),
			Nickname:  nickname,
			UserID:    fmt.Sprint(m["uid"]),
			Timestamp: int64(m["ctime"].(float64)),
			Profile:   profile,
			Extras:    extras,
			Raw:       m,
		}
		c.emit(et, msg)
	}
}

func (c *MsgzzkClient) sendPong() {
	pong := map[string]interface{}{"ver": "3", "cmd": 10011}
	websocket.JSON.Send(c.WS, pong)
	c.emit(EventLog, "pong sent (cmd 10011)")
}

func (c *MsgzzkClient) Close() {
	close(c.Quit)
	if c.WS != nil {
		c.WS.Close()
	}
	c.emit(EventLog, "disconnected")
}
