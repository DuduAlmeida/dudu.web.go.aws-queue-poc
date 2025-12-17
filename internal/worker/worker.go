package worker

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqsTypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// Item representa o objeto para o DynamoDB.
type Item struct {
	ID          string `dynamodbav:"ID"`
	Timestamp   string `dynamodbav:"Timestamp"`
	MessageBody string `dynamodbav:"MessageBody"`
	Source      string `dynamodbav:"Source"`
}

type Worker struct {
	sqsClient *sqs.Client
	dbClient  *dynamodb.Client
	queueURL  string
}

func NewWorker(sqs *sqs.Client, db *dynamodb.Client) *Worker {
	return &Worker{sqsClient: sqs, dbClient: db, queueURL: "http://sqs.us-east-1.localhost.localstack.cloud:4566/000000000000/go-poc-queue"}
}

func (w *Worker) SaveToDynamoDB(ctx context.Context, body string) error {
	id := fmt.Sprintf("msg-%d", time.Now().UnixNano())
	item := Item{
		ID:          id,
		Timestamp:   time.Now().Format(time.RFC3339),
		MessageBody: body,
		Source:      "SQS-Go-Consumer-Fx",
	}

	av, err := attributevalue.MarshalMap(item)
	if err != nil {
		return err
	}

	_, err = w.dbClient.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String("GoAWSPoCTable"),
		Item:      av,
	})
	return err
}

func (w *Worker) StartConsumer(ctx context.Context) {
	log.Println("[CONSUMER] Iniciando via Fx Lifecycle...")
	for {
		select {
		case <-ctx.Done():
			return
		default:
			output, err := w.sqsClient.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
				QueueUrl:            aws.String(w.queueURL),
				MaxNumberOfMessages: 10,
				WaitTimeSeconds:     5,
			})
			if err != nil {
				time.Sleep(2 * time.Second)
				continue
			}

			var wg sync.WaitGroup
			for _, msg := range output.Messages {
				wg.Add(1)
				go func(m sqsTypes.Message) {
					defer wg.Done()
					if err := w.SaveToDynamoDB(ctx, *m.Body); err == nil {
						w.sqsClient.DeleteMessage(ctx, &sqs.DeleteMessageInput{
							QueueUrl:      aws.String(w.queueURL),
							ReceiptHandle: m.ReceiptHandle,
						})
						log.Printf("[CONSUMER] Processada: %s", *m.MessageId)
					}
				}(msg)
			}
			wg.Wait()
		}
	}
}

func (w *Worker) RunProducer(ctx context.Context, num int) {
	log.Printf("[PRODUCER] Enviando %d mensagens...", num)
	for i := 1; i <= num; i++ {
		w.sqsClient.SendMessage(ctx, &sqs.SendMessageInput{
			MessageBody: aws.String(fmt.Sprintf("Mensagem Fx #%d", i)),
			QueueUrl:    aws.String(w.queueURL),
		})
	}
	log.Println("[PRODUCER] Concluído.")
}
