# Variáveis
LOCALSTACK_CONTAINER = localstack
PRODUCER_ACTION = producer
CONSUMER_ACTION = consumer
BUILD_TARGET = main

.PHONY: setup start down clean producer consumer test

# ==============================================================================
# COMANDOS PRINCIPAIS
# ==============================================================================

# Inicia o LocalStack e o Consumidor Go em background
start:
	@echo "=========================================="
	@echo "1. Iniciando LocalStack (Docker Compose)"
	@echo "=========================================="
	cd ./.dev && docker-compose up -d

	pwd 

	@echo "=========================================="
	@echo "2. Criando componentes do LocalStack"
	@echo "=========================================="
	./.dev/cli/bootstrap-localstack.sh

	@echo "=========================================="
	@echo "3. Compilando e Iniciando Consumidor Go (Background)"
	@echo "=========================================="
	go build -o $(BUILD_TARGET) main.go
	./$(BUILD_TARGET) $(CONSUMER_ACTION) &
	@echo "PID do Consumidor (Background): $$!"
	@echo "Você pode rodar 'make producer' em outro terminal."

# Roda o Produtor Go
producer:
	@echo "=========================================="
	@echo "Iniciando Produtor Go (Enviando 5 mensagens)"
	@echo "=========================================="
	@go run main.go $(PRODUCER_ACTION) 5

consumer:
	@echo "=========================================="
	@echo "Iniciando Consumidor Go (Recebendo 5 mensagens)"
	@echo "=========================================="
	@go run main.go $(CONSUMER_ACTION) 5

# ==============================================================================
# COMANDOS DE GERENCIAMENTO
# ==============================================================================

# Para e remove os contêineres e a aplicação Go em background
down:
	@echo "=========================================="
	@echo "Encerrando LocalStack e Consumidor Go"
	@echo "=========================================="
	-pkill -f "./$(BUILD_TARGET) $(CONSUMER_ACTION)"
	cd .dev/ && docker-compose down

# Remove binários e limpa arquivos gerados
clean:
	@echo "Limpando binários..."
	rm -f $(BUILD_TARGET)

# Comando para rodar tudo
test: start producer down
