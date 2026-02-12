package agent

import (
	"fmt"
	"time"

	"github.com/qiuzhanghua/muclaw/internal/channels"
)

type Agent struct {
	channels []channels.Channel
}

func NewAgent() *Agent {
	return &Agent{}
}

func (a *Agent) AddChannel(ch channels.Channel) {
	ch.SetMessageHandler(a.handleMessage)
	a.channels = append(a.channels, ch)
}

func (a *Agent) Start() error {
	for _, ch := range a.channels {
		if err := ch.Start(); err != nil {
			return err
		}
	}
	return nil
}

func (a *Agent) Stop() {
	for _, ch := range a.channels {
		ch.Stop()
	}
}

func (a *Agent) handleMessage(msg channels.Message) {
	fmt.Printf("Agent received: %s\n", msg.Text)
	reply := channels.Message{
		ID:        fmt.Sprintf("%d", time.Now().UnixNano()),
		Channel:   msg.Channel,
		Sender:    "muclaw",
		Text:      "Echo: " + msg.Text,
		Timestamp: time.Now().Unix(),
	}
	for _, ch := range a.channels {
		if ch.Name() == msg.Channel {
			ch.Send(reply)
			break
		}
	}
}
