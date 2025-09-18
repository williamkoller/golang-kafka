package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

type User struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

func main() {
	ctx := context.Background()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092", "localhost:9093", "localhost:9094"},
		Topic:   "dead-letter-topic",
		GroupID: "dlt-reader",
	})

	defer reader.Close()

	fmt.Println("📥 Lendo mensagens do Dead Letter Topic...")

	for {
		m, err := reader.ReadMessage(ctx)
		if err != nil {
			log.Printf("Erro ao ler mensagem do DLT: %v", err)
			continue
		}

		var user User
		err = json.Unmarshal(m.Value, &user)
		if err != nil {
			log.Printf("Erro ao desserializar mensagem: %v", err)
			continue
		}

		fmt.Printf("🚨 Falhou: %s <%s> (offset %d)\n", user.Name, user.Email, m.Offset)
	}
}
