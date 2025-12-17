package config

type AppConfig struct {
	DynamoDB DynamoDBConfig
	SQS      SQSConfig
}

type SQSConfig struct {
	Region   string
	QueueURL string
	MaxRetry int
	Endpoint string
}

type DynamoDBConfig struct {
	Region   string
	Endpoint string
	MaxRetry int
}
