package persistence

import (
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/config"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/domain/message"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"go.uber.org/fx"
)

var Module = fx.Module("persistence",
	fx.Provide(
		ProvideMessageRepository,
	),
)

func ProvideMessageRepository(cfg *config.AppConfig, dynamoDB *dynamodb.Client) message.MessageRepository {
	return NewDynamoDBMessageRepository(dynamoDB)
}
