package endpoint

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"

	"github.com/segmentio/kafka-go"
)

var writer *kafka.Writer

type Example struct {
	Text string `json:"text"`
}

type MessageKafka struct {
	Text  string
	Stage int
}

func Endpoint(w http.ResponseWriter, r *http.Request, ctx context.Context) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var text Example

	if err := json.NewDecoder(r.Body).Decode(&text); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	var msgKafka MessageKafka = MessageKafka{
		Text:  text.Text,
		Stage: 1,
	}

	payload, err := json.Marshal(msgKafka)

	if err != nil {
		log.Println("json marshal error:", err)
		return
	}

	writer = kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{os.Getenv("KAFKA_BROKERS")},
		Topic:   "my-topic",
	})
	defer writer.Close()

	errKafka := writer.WriteMessages(ctx, kafka.Message{
		Value: payload,
	})
	if errKafka != nil {
		fmt.Println("Ошибка", errKafka)
		return
	}

	json.NewEncoder(w).Encode(map[string]string{
		"text": "Hello",
	})
}
