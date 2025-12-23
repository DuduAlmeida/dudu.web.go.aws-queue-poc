package queue

import (
	"context"

	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/driven/queue"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"go.uber.org/fx"
)

// Module expõe todas as dependências de infraestrutura de uma vez
var Module = fx.Module("queue",
	fx.Provide(
		ProvideQueue,
	),
)

func ProvideQueue(ctx context.Context, client *sqs.Client) queue.QueueRepository {
	return NewSQSQueueAdapter(client)
}
