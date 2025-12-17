package services

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/domain/message"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/driven/queue"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/shared/uuid"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqsTypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type MessageService struct {
	sqsClient         *sqs.Client
	dbClient          *dynamodb.Client
	queue             queue.Queue
	messageRepository message.MessageRepository
	queueName         string
	queueURL          string
}

func NewMessageService(sqs *sqs.Client, db *dynamodb.Client, queue queue.Queue, messageRepository message.MessageRepository) *MessageService {
	return &MessageService{
		sqsClient:         sqs,
		dbClient:          db,
		queue:             queue,
		queueName:         "go-poc-queue",
		messageRepository: messageRepository,
		queueURL:          "http://sqs.us-east-1.localhost.localstack.cloud:4566/000000000000/go-poc-queue",
	}
}

func (s *MessageService) SaveToDynamoDB(ctx context.Context, body string) error {
	id := fmt.Sprintf("msg-%d", time.Now().UnixNano())
	item := message.Message{
		ID:          id,
		Timestamp:   time.Now().Format(time.RFC3339),
		MessageBody: body,
		Source:      "SQS-Go-Consumer-Fx",
	}

	av, err := attributevalue.MarshalMap(item)
	if err != nil {
		return err
	}

	_, err = s.dbClient.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String("Messages"),
		Item:      av,
	})
	return err
}

func (s *MessageService) StartConsumer(ctx context.Context) {
	log.Println("[CONSUMER] Iniciando via Fx Lifecycle...")
	for {
		select {
		case <-ctx.Done():
			return
		default:
			output, err := s.sqsClient.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
				QueueUrl:            aws.String(s.queueURL),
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
					if err := s.SaveToDynamoDB(ctx, *m.Body); err == nil {
						s.sqsClient.DeleteMessage(ctx, &sqs.DeleteMessageInput{
							QueueUrl:      aws.String(s.queueURL),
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

func (s *MessageService) RunProducer(ctx context.Context, num int) {
	log.Printf("[PRODUCER] Enviando %d mensagens...", num)
	for i := 1; i <= num; i++ {
		s.sqsClient.SendMessage(ctx, &sqs.SendMessageInput{
			MessageBody: aws.String(fmt.Sprintf("Mensagem Fx #%d", i)),
			QueueUrl:    aws.String(s.queueURL),
		})
	}
	log.Println("[PRODUCER] Concluído.")
}

func (s *MessageService) Consumer(ctx context.Context) {
	msgChan, err := s.queue.Consume(ctx, s.queueName)
	if err != nil {
		fmt.Printf("error consuming queue %s\n", err.Error())
		return
	}

	for msg := range msgChan {
		go func(m queue.Message) {
			domainMsg := &message.Message{
				ID:          m.ID,
				MessageBody: m.Body,
				Timestamp:   time.Now().Format(time.RFC3339),
				Source:      "SQS-Go-Consumer",
			}

			err := s.messageRepository.Save(ctx, domainMsg)
			if err != nil {
				log.Printf("[ERRO] Falha ao salvar mensagem %s: %v", m.ID, err)
				return
			}

			err = s.queue.DeleteByMessageID(ctx, s.queueName, m.ID)
			if err != nil {
				log.Printf("[ERRO] Falha ao deletar mensagem %s: %v", m.ID, err)
				return
			}

			log.Printf("[CONSUMER] Processada e Deletada: %s", m.ID)
		}(msg)
	}
}

func (s *MessageService) Producer(ctx context.Context, num int) {
	for i := 1; i <= num; i++ {
		s.queue.Publish(ctx, s.queueName, queue.Message{
			ID:   uuid.Generate(),
			Body: fmt.Sprintf("Mensagem Fx #%d", i),
		})
	}
}
