```text
  __  __  _____  _____ _____________  __
 |  \/  |/ ____|/ ____|___  /___  / |/ /
 | \  / | (___ | |  __   / /   / /| ' / 
 | |\/| |\___ \| | |_ | / /   / / |  <  
 | |  | |____) | |__| |/ /__ / /__| . \ 
 |_|  |_|_____/ \_____/_____/_____|_|\_\
                                        
```

# 메세직(MSGZZK)

네이버 치지직(CHZZK) 방송의 실시간 채팅을 수신하기 위한 **비공식** Go 패키지입니다.
채팅 송신이나 인증 등 고급 기능이 필요하다면, 공식 네이버 치지직 API 사용을 권장드립니다.

**주의!** 이 패키지는 단순한 실시간 채팅 수신(읽기 전용) 기능만 제공합니다.

<br>

This is an unofficial Go package for receiving real-time chat from Naver’s CHZZK broadcast.
For advanced features like chat transmission or authentication, we recommend using the official CHZZK API.

**Warning!** This package only supports reading real-time chat messages via WebSocket.

## 특징(FEATURES)

- 실시간 채팅 수신(WSS)
- 일반 채팅 / 도네이션 / 기타 이벤트 스트림 처리
- 콜백 기반 이벤트 시스템(chat, donation, log, error, connect)
- 최소 의존성(golang.org/x/net/websocket only)
- 가벼운 구조, 고루틴 기반 비동기 이벤트 처리

<br>

- Real-time chat reception via WebSocket
- Supports event streams: chat, donation, system, etc.
- Callback-based event handling system
- Minimal dependencies (golang.org/x/net/websocket)
- Lightweight and goroutine-based async architecture

## 지원 환경(ENVIRONMENT SUPPORT)

Go 1.21 이상

<br>

Go 1.21 or higher

## 설치(INSTALLATION)

```bash
go get github.com/ttaemil-i/msgzzk-go/msgzzk
```

## 빠른 시작(QUICK START)
```go
package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/ttaemil-i/msgzzk-go/msgzzk"
)

func main() {
	// https://chzzk.naver.com/live/{CHANNEL_ID}
	client := msgzzk.NewMsgzzkClient("CHANNEL_ID")

	client.On(msgzzk.EventLog, func(t msgzzk.EventType, p interface{}) {
		fmt.Println("[LOG]", p)
	})

	client.On(msgzzk.EventChat, func(t msgzzk.EventType, p interface{}) {
		msg := p.(msgzzk.ChatMessage)
		fmt.Printf("[CHAT] %s: %s\n", msg.Nickname, msg.Content)
	})

	client.On(msgzzk.EventDonation, func(t msgzzk.EventType, p interface{}) {
		msg := p.(msgzzk.ChatMessage)
		fmt.Printf("[DONATION] %s: %s\n", msg.Nickname, msg.Content)
	})

	client.On(msgzzk.EventError, func(t msgzzk.EventType, p interface{}) {
		fmt.Println("[ERROR]", p)
	})

	if err := client.Connect(); err != nil {
		fmt.Println("Connect error:", err)
		return
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	client.Close()
}
```

## 이벤트 종류(EVENT TYPE)
| EVENT | DESCRIPTION |
| :--- | :--- |
| EventConnect | WSS 연결 완료 |
| EventChat | 일반 채팅 |
| EventDonation | 도네이션 채팅 |
| EventError | 오류 발생 |
| EventLog | 내부 로그 |

## 의존성(DEPENDENCIES)

[golang.org/x/net/websocket](golang.org/x/net/websocket) (BSD-style License)

## 라이선스(LICENSE)
MIT License
Copyright (c) 2025 ttaemil-i