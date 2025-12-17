package aws

import (
	"context"

	"github.com/DuduAlmeida/dudu.web.go.aws-queue-poc/config"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

func ProvideSQSClient(cfg *config.AppConfig, ctx context.Context) *sqs.Client {
	var awsConfig aws.Config
	awsConfig, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRetryer(func() aws.Retryer {
			return retry.AddWithMaxAttempts(retry.NewStandard(), cfg.SQS.MaxRetry)
		}),
		awsconfig.WithRegion(cfg.SQS.Region),
	)

	if err != nil {
		panic(err)
	}

	client := sqs.NewFromConfig(awsConfig, func(o *sqs.Options) {
		if cfg.SQS.Endpoint != "" {
			o.BaseEndpoint = &cfg.SQS.Endpoint
		}
	})

	return client
}
