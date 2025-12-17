package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqsTypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

const (
	// Configurações para LocalStack
	AWS_REGION          = "us-east-1"
	DYNAMODB_TABLE_NAME = "GoAWSPoCTable"
	SQS_QUEUE_NAME      = "go-poc-queue"
	LOCALSTACK_ENDPOINT = "http://localhost:4566"
)

// Item representa o objeto que será salvo no DynamoDB.
type Item struct {
	ID          string `dynamodbav:"ID"`
	Timestamp   string `dynamodbav:"Timestamp"`
	MessageBody string `dynamodbav:"MessageBody"`
	Source      string `dynamodbav:"Source"`
}

// ---------------------- Funções de Serviço ----------------------

// saveToDynamoDB salva o conteúdo de uma mensagem SQS no DynamoDB.
func saveToDynamoDB(ctx context.Context, dbClient *dynamodb.Client, body string) error {
	// Cria um ID único simples para a chave primária
	id := fmt.Sprintf("msg-%d", time.Now().UnixNano())

	item := Item{
		ID:          id,
		Timestamp:   time.Now().Format(time.RFC3339),
		MessageBody: body,
		Source:      "SQS-Go-Consumer",
	}

	av, err := attributevalue.MarshalMap(item)
	if err != nil {
		return fmt.Errorf("falha ao transformar o item em AttributeValue: %v", err)
	}

	input := &dynamodb.PutItemInput{
		TableName: aws.String(DYNAMODB_TABLE_NAME),
		Item:      av,
	}

	_, err = dbClient.PutItem(ctx, input)
	if err != nil {
		return fmt.Errorf("falha ao salvar item no DynamoDB: %v", err)
	}

	log.Printf("   [DB] Sucesso: Item ID '%s' salvo no DynamoDB.", id)
	return nil
}

// SQSProducer envia um lote de mensagens para a fila.
func SQSProducer(ctx context.Context, sqsClient *sqs.Client, queueURL string, numMessages int) error {
	log.Printf("[PRODUCER] Enviando %d mensagens para a fila SQS (%s)...", numMessages, queueURL)

	for i := 1; i <= numMessages; i++ {
		body := fmt.Sprintf("Mensagem de teste #%d", i)

		input := &sqs.SendMessageInput{
			MessageBody: aws.String(body),
			QueueUrl:    aws.String(queueURL),
		}

		_, err := sqsClient.SendMessage(ctx, input)
		if err != nil {
			return fmt.Errorf("falha ao enviar mensagem #%d: %v", i, err)
		}
		log.Printf("[PRODUCER] Mensagem #%d enviada: '%s'", i, body)
	}

	log.Println("[PRODUCER] Todas as mensagens enviadas com sucesso.")
	return nil
}

// SQSConsumer recebe mensagens continuamente, processa e exclui.
func SQSConsumer(ctx context.Context, sqsClient *sqs.Client, dbClient *dynamodb.Client, queueURL string) {
	log.Println("[CONSUMER] Iniciando consumo da fila SQS...")

	for {
		// 1. Receber mensagens
		receiveInput := &sqs.ReceiveMessageInput{
			QueueUrl:            aws.String(queueURL),
			MaxNumberOfMessages: 10,
			WaitTimeSeconds:     10, // Diminuído o Long polling para reagir mais rápido em testes locais
		}

		output, err := sqsClient.ReceiveMessage(ctx, receiveInput)
		if err != nil {
			log.Printf("[CONSUMER] Erro ao receber mensagens: %v", err)
			time.Sleep(5 * time.Second)
			continue
		}

		if len(output.Messages) == 0 {
			//log.Println("[CONSUMER] Nenhuma mensagem recebida. Aguardando...")
			continue
		}

		// 2. Processar e excluir mensagens (Paralelizado com WaitGroup)
		var wg sync.WaitGroup
		for _, message := range output.Messages {
			wg.Add(1)
			go func(msg sqsTypes.Message) {
				defer wg.Done()

				body := aws.ToString(msg.Body)
				log.Printf("[CONSUMER] Mensagem recebida: (ID: %s, Body: '%s')", aws.ToString(msg.MessageId), body)

				// ---- LÓGICA DE NEGÓCIO: SALVAR NO DYNAMODB ----
				err := saveToDynamoDB(ctx, dbClient, body)
				if err != nil {
					log.Printf("[CONSUMER] Erro ao processar mensagem e salvar no DB: %v", err)
					return // Não deleta a mensagem
				}
				// ------------------------------------------------

				// 3. Excluir mensagem da fila
				deleteInput := &sqs.DeleteMessageInput{
					QueueUrl:      aws.String(queueURL),
					ReceiptHandle: msg.ReceiptHandle,
				}
				_, err = sqsClient.DeleteMessage(ctx, deleteInput)
				if err != nil {
					log.Printf("[CONSUMER] Erro ao deletar mensagem ID %s: %v", aws.ToString(msg.MessageId), err)
				} else {
					log.Printf("[CONSUMER] Sucesso: Mensagem ID %s deletada.", aws.ToString(msg.MessageId))
				}
			}(message)
		}
		wg.Wait()
	}
}

// getQueueURL obtém o URL da fila SQS a partir do seu nome (necessário para LocalStack)
func getQueueURL(ctx context.Context, sqsClient *sqs.Client, queueName string) (string, error) {
	input := &sqs.GetQueueUrlInput{
		QueueName: aws.String(queueName),
	}
	result, err := sqsClient.GetQueueUrl(ctx, input)
	if err != nil {
		return "", err
	}
	return aws.ToString(result.QueueUrl), nil
}

// ---------------------- Função Principal ----------------------

func main() {
	ctx := context.Background()

	// 1. Carrega a configuração padrão e aplica o Resolver customizado para o LocalStack
	customResolver := aws.EndpointResolverWithOptionsFunc(func(service, region string, options ...interface{}) (aws.Endpoint, error) {
		return aws.Endpoint{
			PartitionID:       "aws",
			URL:               LOCALSTACK_ENDPOINT, // Aponta para o Docker
			SigningRegion:     region,
			HostnameImmutable: true,
		}, nil
	})

	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(AWS_REGION), config.WithEndpointResolverWithOptions(customResolver))
	if err != nil {
		log.Fatalf("falha ao carregar configuração AWS: %v", err)
	}

	// 4. Cria clientes SQS e DynamoDB usando a configuração do LocalStack
	sqsClient := sqs.NewFromConfig(cfg)
	dbClient := dynamodb.NewFromConfig(cfg)

	// 5. Obtém o QueueURL a partir do nome (necessário no LocalStack)
	queueURL, err := getQueueURL(ctx, sqsClient, SQS_QUEUE_NAME)
	if err != nil {
		log.Fatalf("falha ao obter URL da fila SQS: %v", err)
	}
	log.Printf("URL da Fila (LocalStack): %s", queueURL)

	// Determina a ação a ser executada
	if len(os.Args) < 2 {
		fmt.Println("Uso: go run main.go [producer|consumer] [num_messages (apenas para producer)]")
		return
	}

	action := os.Args[1]

	switch action {
	case "producer":
		num := 5 // Padrão
		if len(os.Args) > 2 {
			if n, err := strconv.Atoi(os.Args[2]); err == nil {
				num = n
			}
		}
		if err := SQSProducer(ctx, sqsClient, queueURL, num); err != nil {
			log.Fatalf("Erro no produtor: %v", err)
		}
	case "consumer":
		SQSConsumer(ctx, sqsClient, dbClient, queueURL)
	default:
		fmt.Printf("Ação desconhecida: %s. Use 'producer' ou 'consumer'.\n", action)
	}
}
