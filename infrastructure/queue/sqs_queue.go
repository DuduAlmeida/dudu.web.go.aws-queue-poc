package queue

import (
	"context"
	"fmt"
	"sync"

	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/driven/queue"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

type SQSQueueAdapter struct {
	client   *sqs.Client
	receipts sync.Map
}

func NewSQSQueueAdapter(client *sqs.Client) queue.QueueRepository {
	return &SQSQueueAdapter{
		client: client,
	}
}

func (s *SQSQueueAdapter) Publish(ctx context.Context, queueName string, msg queue.Message) error {
	queueURL, err := s.getQueueURL(ctx, queueName)
	if err != nil {
		return fmt.Errorf("error getting url: %s", err.Error())
	}

	_, err = s.client.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:       aws.String(queueURL),
		MessageBody:    aws.String(msg.Body),
		MessageGroupId: aws.String(msg.ID),
	})
	if err != nil {
		return fmt.Errorf("failed to publish to SQS: %w", err)
	}
	return nil
}

func (s *SQSQueueAdapter) ConsumeAsync(ctx context.Context, queueName string) (<-chan queue.Message, error) {
	out := make(chan queue.Message)

	queueURL, err := s.getQueueURL(ctx, queueName)
	if err != nil {
		close(out)
		return out, fmt.Errorf("error getting url: %s", err.Error())
	}

	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			default:
				output, err := s.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
					QueueUrl:            aws.String(queueURL),
					MaxNumberOfMessages: 10,
					WaitTimeSeconds:     20, // Long Polling
				})
				if err != nil {
					continue
				}

				for _, sqsMsg := range output.Messages {
					msg := queue.Message{
						ID:   *sqsMsg.MessageId,
						Body: *sqsMsg.Body,
					}

					// Guardar o ReceiptHandle para poder deletar a mensagem no DeleteByMessageID
					s.receipts.Store(msg.ID, *sqsMsg.ReceiptHandle)
					out <- msg
				}
			}
		}
	}()

	return out, nil
}

func (s *SQSQueueAdapter) DeleteByMessageID(ctx context.Context, queueName string, msgID string) error {
	queueURL, err := s.getQueueURL(ctx, queueName)
	if err != nil {
		return fmt.Errorf("error getting url: %s", err.Error())
	}

	handle, ok := s.receipts.Load(msgID)
	if !ok {
		return fmt.Errorf("receipt handle not found for message: %s", msgID)
	}

	_, err = s.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueURL),
		ReceiptHandle: aws.String(handle.(string)),
	})

	if err == nil {
		s.receipts.Delete(msgID)
	}

	return err
}

func (s *SQSQueueAdapter) getQueueURL(ctx context.Context, queueName string) (string, error) {
	result, err := s.client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{
		QueueName: aws.String(queueName),
	})
	if err != nil {
		return "", err
	}
	return aws.ToString(result.QueueUrl), nil
}
