package queue

import (
	"context"

	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/shared/transform"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/shared/uuid"
)

type Message struct {
	ID   string
	Body string
}

func NewMessage(body string) Message {
	bodyStringfied, _ := transform.InterfaceToJson(body)
	return Message{
		ID:   uuid.Generate(),
		Body: bodyStringfied,
	}
}

type QueueRepository interface {
	Publish(ctx context.Context, destiny string, msg Message) error
	ConsumeAsync(ctx context.Context, destiny string) (<-chan Message, error)
	DeleteByMessageID(ctx context.Context, destiny string, msgID string) error
}
