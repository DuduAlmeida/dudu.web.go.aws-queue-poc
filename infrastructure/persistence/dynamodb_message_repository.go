package persistence

import (
	"context"
	"fmt"
	"strings"

	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/domain/message"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/shared/transform"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

type DynamoDBMessageRepository struct {
	dynamoDB  *dynamodb.Client
	tableName string
}

func NewDynamoDBMessageRepository(dynamoDB *dynamodb.Client) *DynamoDBMessageRepository {
	return &DynamoDBMessageRepository{
		dynamoDB:  dynamoDB,
		tableName: "Messages",
	}
}

func (r *DynamoDBMessageRepository) Save(ctx context.Context, m *message.Message) error {
	if m == nil {
		return fmt.Errorf("[DynamoDB] message cannot be nil")
	}

	item := transform.StructToDynamoDBMap(m)

	_, err := r.dynamoDB.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(r.tableName),
		Item:      item,
	})

	if err != nil {
		return fmt.Errorf("[DynamoDB] failed to save message: %w", err)
	}

	return nil
}

func (r *DynamoDBMessageRepository) GetAll(ctx context.Context) (list message.MessageList, e error) {
	list = message.MessageList{}

	scanOutput, err := r.dynamoDB.Scan(ctx, &dynamodb.ScanInput{
		TableName: aws.String(r.tableName),
	})
	if err != nil {
		errorMessage := err.Error()
		if strings.Contains(errorMessage, "not found") {
			return list, nil
		}

		return list, err
	}

	for _, item := range scanOutput.Items {
		message := transform.DynamoDBMapToStruct[message.Message](item)
		if message == nil {
			continue
		}
		list = append(list, *message)
	}

	return list, nil
}
