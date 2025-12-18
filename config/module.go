package config

import "go.uber.org/fx"

var Module = fx.Module("persistence",
	fx.Provide(
		ProvideAppConfig,
	),
)

func ProvideAppConfig() *AppConfig {
	return &AppConfig{
		DynamoDB: DynamoDBConfig{
			Region:   "us-east-1",
			Endpoint: "http://localhost:4566",
			MaxRetry: 10,
		},
		SQS: SQSConfig{
			Region:   "us-east-1",
			Endpoint: "http://localhost:4566",
			MaxRetry: 10,
		},
	}
}
