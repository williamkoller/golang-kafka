package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

type User struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

const (
	maxRetries      = 3
	retryDelay      = time.Second
	deadLetterTopic = "dead-letter-topic"
)

func main() {
	ctx := context.Background()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{"localhost:9092", "localhost:9093", "localhost:9094"},
		Topic:          "golang-kafka",
		GroupID:        "golang-kafka-group-id",
		CommitInterval: 0,
	})

	defer reader.Close()

	dltWriter := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{"localhost:9092", "localhost:9093", "localhost:9094"},
		Topic:    deadLetterTopic,
		Balancer: &kafka.LeastBytes{},
	})

	defer dltWriter.Close()

	fmt.Println("Iniciando consumer com retry + DLT...")

	for {
		m, err := reader.FetchMessage(ctx)
		if err != nil {
			log.Printf("Erro ao buscar mensagem: %v", err)
			continue
		}

		var user User
		err = json.Unmarshal(m.Value, &user)
		if err != nil {
			log.Printf("Erro ao fazer unmarshal: %v", err)
			continue
		}

		var success bool
		for attempt := 1; attempt <= maxRetries; attempt++ {
			err = processUser(user)
			if err == nil {
				success = true
				break
			}
			log.Printf("Tentativa %d falhou para %s: %v", attempt, user.Email, err)
			time.Sleep(retryDelay)
		}

		if success {
			if err := reader.CommitMessages(ctx, m); err != nil {
				log.Printf("Erro ao commitar: %v", err)
			} else {
				fmt.Printf("✅ Processado e commitado: %s\n", user.Email)
			}
		} else {
			log.Printf("❌ Falha final. Enviando %s para DLT", user.Email)
			if err := dltWriter.WriteMessages(ctx, m); err != nil {
				log.Printf("Erro ao enviar para DLT: %v", err)
			} else {
				fmt.Printf("📤 Usuário %s enviado à Dead Letter Topic.\n", user.Email)
			}
		}
	}
}

func processUser(user User) error {
	if user.Name == "" || user.Email == "" {
		return fmt.Errorf("usuário inválido")
	}
	return nil
}
