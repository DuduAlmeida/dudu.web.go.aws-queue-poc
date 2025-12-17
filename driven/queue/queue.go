package queue

import "context"

type Message struct {
	ID   string
	Body string
}

type Queue interface {
	Publish(ctx context.Context, destiny string, msg Message) error
	Consume(ctx context.Context, destiny string) (<-chan Message, error)
	DeleteByMessageID(ctx context.Context, destiny string, msgID string) error
}
