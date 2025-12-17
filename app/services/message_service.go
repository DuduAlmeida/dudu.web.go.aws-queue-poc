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
)

type MessageService struct {
	queue             queue.Queue
	messageRepository message.MessageRepository
	queueName         string
}

func NewMessageService(queue queue.Queue, messageRepository message.MessageRepository) *MessageService {
	return &MessageService{
		queue:             queue,
		queueName:         "messages-queue",
		messageRepository: messageRepository,
	}
}

func (s *MessageService) Consumer(ctx context.Context) {
	fmt.Println("[CONSUMER] start to process")
	msgChan, err := s.queue.Consume(ctx, s.queueName)
	if err != nil {
		fmt.Printf("[CONSUMER] error consuming queue %s\n", err.Error())
		return
	}

	var wg sync.WaitGroup

	for msg := range msgChan {
		wg.Add(1)

		go func(m queue.Message) {
			defer wg.Done()

			domainMsg := &message.Message{
				ID:          m.ID,
				MessageBody: m.Body,
				Timestamp:   time.Now().Format(time.RFC3339),
				Source:      "SQS-Go-Consumer",
			}

			err := s.messageRepository.Save(ctx, domainMsg)
			if err != nil {
				log.Printf("[CONSUMER] error saving message %s: %v", m.ID, err)
				return
			}

			err = s.queue.DeleteByMessageID(ctx, s.queueName, m.ID)
			if err != nil {
				log.Printf("[CONSUMER] error deleting from queue %s: %v", m.ID, err)
				return
			}

			log.Printf("[CONSUMER] consume one message with success: %s", m.ID)
		}(msg)

		log.Println("[CONSUMER] Waiting consumer ...")
		wg.Wait()
		log.Println("[CONSUMER] Received all messages!")
	}
}

func (s *MessageService) Producer(ctx context.Context, num int) error {
	log.Printf("[PRODUCER] sending %d messages...", num)
	for i := 1; i <= num; i++ {
		err := s.queue.Publish(ctx, s.queueName, queue.Message{
			ID:   uuid.Generate(),
			Body: fmt.Sprintf("Mensagem Fx #%d", i),
		})
		if err != nil {
			log.Println(err)
			return err
		}
	}
	log.Println("[PRODUCER] finished.")

	return nil
}
