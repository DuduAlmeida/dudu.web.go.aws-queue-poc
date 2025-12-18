package lambdas

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/config"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/domain/message"
	infraAws "github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/infrastructure/aws"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/infrastructure/persistence"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/shared/transform"
	"github.com/aws/aws-lambda-go/lambda"
)

var messageRepository message.MessageRepository

func init() {
	ctx := context.TODO()

	appConfig := config.ProvideAppConfig()
	dbClient := infraAws.ProvideDynamoDBClient(appConfig, ctx)

	messageRepository = persistence.ProvideMessageRepository(appConfig, dbClient)
}

func handler(ctx context.Context) (string, error) {
	messages, err := messageRepository.GetAll(ctx)
	if err != nil {
		return "", err
	}

	jsonData, err := transform.InterfaceToJson(messages)
	if err != nil {
		return "", err
	}

	fileName := fmt.Sprintf("/tmp/report-%s.json", time.Now().Format("20060102-150405"))

	err = os.WriteFile(fileName, []byte(jsonData), 0644)
	if err != nil {
		return "", fmt.Errorf("erro ao salvar arquivo: %v", err)
	}

	return "Relatório gerado", nil
}

func main() {
	lambda.Start(handler)
}
