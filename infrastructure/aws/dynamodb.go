package aws

import (
	"context"

	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/config"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

func ProvideDynamoDBClient(cfg *config.AppConfig, ctx context.Context) *dynamodb.Client {
	var awsConfig aws.Config
	awsConfig, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRetryer(func() aws.Retryer {
			return retry.AddWithMaxAttempts(retry.NewStandard(), cfg.DynamoDB.MaxRetry)
		}),
		awsconfig.WithRegion(cfg.DynamoDB.Region),
	)

	if err != nil {
		panic(err)
	}

	client := dynamodb.NewFromConfig(awsConfig, func(o *dynamodb.Options) {
		if cfg.DynamoDB.Endpoint != "" {
			o.BaseEndpoint = &cfg.DynamoDB.Endpoint
		}
	})

	return client
}
