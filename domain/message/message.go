package message

type Message struct {
	ID          string
	Timestamp   string
	MessageBody string
	Source      string
}

type MessageList []Message
