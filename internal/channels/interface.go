package channels

type Message struct {
	ID        string
	Channel   string
	Sender    string
	Text      string
	Timestamp int64
}

type Channel interface {
	Name() string
	Start() error
	Stop() error
	Send(msg Message) error
	SetMessageHandler(handler func(Message))
}
