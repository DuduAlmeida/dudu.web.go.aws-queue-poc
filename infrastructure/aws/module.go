package aws

import "go.uber.org/fx"

var Module = fx.Module("aws-infra",
	fx.Provide(
		ProvideSQSClient,
		ProvideDynamoDBClient,
	),
)
