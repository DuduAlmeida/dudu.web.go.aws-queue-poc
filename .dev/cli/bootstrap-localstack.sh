#!/bin/bash

# Configurações
REGION="us-east-1"
SQS_QUEUE_NAME="go-poc-queue"
DYNAMODB_TABLE_NAME="GoAWSPoCTable"
ENDPOINT_URL="http://localhost:4566"

echo "----------------------------------------------------"
echo "Configurando recursos da AWS no LocalStack..."
echo "----------------------------------------------------"

# 1. Cria a Fila SQS
echo "📦 Criando fila SQS: $SQS_QUEUE_NAME"
aws sqs create-queue \
    --endpoint-url "$ENDPOINT_URL" \
    --queue-name $SQS_QUEUE_NAME \
    --region $REGION

# 2. Cria a Tabela DynamoDB
echo "🗂️  Criando tabela DynamoDB: $DYNAMODB_TABLE_NAME"
aws dynamodb create-table \
  --endpoint-url "$ENDPOINT_URL" \
  --table-name $DYNAMODB_TABLE_NAME \
  --key-schema AttributeName=ID,KeyType=HASH \
  --attribute-definitions AttributeName=ID,AttributeType=S \
  --provisioned-throughput ReadCapacityUnits=5,WriteCapacityUnits=5 \
  --region $REGION

echo "----------------------------------------------------"
echo "✅ Recursos criados com sucesso!"
echo "----------------------------------------------------"

# Listagem para verificação rápida
# echo "Listando filas SQS:"
# aws sqs list-queues --endpoint-url "$ENDPOINT_URL"

# echo -e "\nListando tabelas DynamoDB:"
# aws dynamodb list-tables