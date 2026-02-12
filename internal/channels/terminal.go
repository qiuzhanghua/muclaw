package channels

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"time"
)

type TerminalChannel struct {
	handler func(Message)
	stopped chan bool
}

func NewTerminalChannel() *TerminalChannel {
	return &TerminalChannel{
		stopped: make(chan bool),
	}
}

func (t *TerminalChannel) Name() string {
	return "terminal"
}

func (t *TerminalChannel) Start() error {
	go t.readLoop()
	return nil
}

func (t *TerminalChannel) Stop() error {
	close(t.stopped)
	return nil
}

func (t *TerminalChannel) Send(msg Message) error {
	fmt.Printf("[%s] %s: %s\n", msg.Channel, msg.Sender, msg.Text)
	return nil
}

func (t *TerminalChannel) SetMessageHandler(handler func(Message)) {
	t.handler = handler
}

func (t *TerminalChannel) readLoop() {
	reader := bufio.NewReader(os.Stdin)
	for {
		select {
		case <-t.stopped:
			return
		default:
			fmt.Print("> ")
			text, err := reader.ReadString('\n')
			if err != nil {
				fmt.Printf("Read error: %v\n", err)
				continue
			}
			text = strings.TrimSpace(text)
			if text == "" {
				continue
			}
			if t.handler != nil {
				msg := Message{
					ID:        fmt.Sprintf("%d", time.Now().UnixNano()),
					Channel:   "terminal",
					Sender:    "user",
					Text:      text,
					Timestamp: time.Now().Unix(),
				}
				t.handler(msg)
			}
		}
	}
}
