package main

import (
	"context"
	"log"
	"os"
	"strconv"

	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/app/services"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/config"
	infraaws "github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/infrastructure/aws"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/infrastructure/persistence"
	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/infrastructure/queue"

	"go.uber.org/fx"
)

func ProvideAppConfig() *config.AppConfig {
	return &config.AppConfig{
		DynamoDB: config.DynamoDBConfig{
			Region:   "us-east-1",
			Endpoint: "http://localhost:4566",
			MaxRetry: 10,
		},
		SQS: config.SQSConfig{
			Region:   "us-east-1",
			Endpoint: "http://localhost:4566",
			MaxRetry: 10,
		},
	}
}

// --- Inicialização do App ---

func main() {
	app := fx.New(
		fx.Provide(
			context.Background,
			ProvideAppConfig,
		),
		infraaws.Module,
		persistence.Module,
		queue.Module,
		services.Module,

		// 2. Invocar a lógica baseada nos argumentos de linha de comando
		fx.Invoke(func(lc fx.Lifecycle, messageService *services.MessageService, shutdown fx.Shutdowner) {
			action := "consumer"
			if len(os.Args) > 1 {
				action = os.Args[1]
			}

			if action == "producer" {
				num := 5
				if len(os.Args) > 2 {
					num, _ = strconv.Atoi(os.Args[2])
				}
				lc.Append(fx.Hook{
					OnStart: func(ctx context.Context) error {
						go func() {
							messageService.Producer(ctx, num)
							shutdown.Shutdown() // Fecha o app após produzir
						}()
						return nil
					},
				})
			} else {
				// Modo Consumer
				lc.Append(fx.Hook{
					OnStart: func(ctx context.Context) error {
						go messageService.Consumer(ctx)
						return nil
					},
					OnStop: func(ctx context.Context) error {
						log.Println("[SHUTDOWN] Parando consumidor...")
						return nil
					},
				})
			}
		}),
	)

	app.Run()
}
