package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/Pallinder/go-randomdata"
	"github.com/segmentio/kafka-go"
)

type User struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

const (
	maxRetries      = 3
	retryDelay      = 1 * time.Second
	deadLetterTopic = "dead-letter-topic"
)

func main() {
	rand.Seed(time.Now().UnixNano())

	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{"localhost:9092", "localhost:9093", "localhost:9094"},
		Topic:    "golang-kafka",
		Balancer: &kafka.LeastBytes{},
	})

	dltWriter := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{"localhost:9092", "localhost:9093", "localhost:9094"},
		Topic:    deadLetterTopic,
		Balancer: &kafka.LeastBytes{},
	})

	defer writer.Close()
	defer dltWriter.Close()

	fmt.Println("Enviando usuários com retry e fallback...")

	for i := 1; i <= 10; i++ {
		user := User{
			Name:  randomdata.FullName(i),
			Email: randomdata.Email(),
		}

		userBytes, err := json.Marshal(user)
		if err != nil {
			log.Printf("Erro ao serializar usuário: %v", err)
			continue
		}

		msg := kafka.Message{
			Key:   []byte(fmt.Sprintf("user-%d", i)),
			Value: userBytes,
		}

		// Retry loop
		var success bool
		for attempt := 1; attempt <= maxRetries; attempt++ {
			// Simula falha com 30% de chance
			if rand.Intn(10) < 3 {
				err = fmt.Errorf("simulated failure")
			} else {
				err = writer.WriteMessages(context.Background(), msg)
			}

			if err == nil {
				success = true
				fmt.Printf("✅ Enviado user-%d com sucesso: %s\n", i, user.Email)
				break
			} else {
				log.Printf("Tentativa %d falhou: %v", attempt, err)
				time.Sleep(retryDelay)
			}
		}

		if !success {
			log.Printf("❌ Envio falhou para user-%d. Redirecionando para DLT...\n", i)
			if err := dltWriter.WriteMessages(context.Background(), msg); err != nil {
				log.Printf("⚠️  Erro ao enviar para DLT: %v", err)
			} else {
				fmt.Printf("📤 Usuário %d enviado para Dead Letter Topic com sucesso.\n", i)
			}
		}
	}
}
