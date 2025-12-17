package aws

import "go.uber.org/fx"

// Module expõe todas as dependências de infraestrutura de uma vez
var Module = fx.Module("aws-infra",
	fx.Provide(
		ProvideSQSClient,
		ProvideDynamoDBClient,
	),
)
