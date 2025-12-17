package message

import (
	"context"
)

type MessageRepository interface {
	Save(ctx context.Context, m *Message) error
}
