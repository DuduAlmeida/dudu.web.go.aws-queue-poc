package persistence

import (
	"context"
	"fmt"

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
