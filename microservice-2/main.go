package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"

	_ "github.com/lib/pq"
)

type MessageKafka struct {
	Text  string
	Stage int
}

var writer *kafka.Writer

func main() {
	host := os.Getenv("DB_HOST")
	user := os.Getenv("DB_USER")
	password := os.Getenv("DB_PASSWORD")
	dbname := os.Getenv("DB_NAME")
	var db *sql.DB

	var msgKafka MessageKafka

	psqlInfo := fmt.Sprintf(
		"host=%s user=%s password=%s dbname=%s sslmode=disable",
		host, user, password, dbname,
	)

	db, err := sql.Open("postgres", psqlInfo)
	if err != nil {
		panic(err)
	}

	if err = db.Ping(); err != nil {
		panic(err)
	}

	fmt.Println("✅ Подключено к PostgreSQL")

	var ctx = context.Background()

	rdb := redis.NewClient(&redis.Options{
		Addr:     os.Getenv("REDIS_HOST") + ":" + os.Getenv("REDIS_PORT"),
		Password: os.Getenv("REDIS_PASSWORD"),
		DB:       0,
	})

	if err := rdb.Ping(ctx).Err(); err != nil {
		panic(err)
	}

	fmt.Println("✅ Подключено к Redis")

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("🔥 Работает! Сервер перезапустился!"))
	})

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{os.Getenv("KAFKA_BROKERS")},
		Topic:   "my-great-topic",
		GroupID: "my-groupID",
	})

	writer = kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{os.Getenv("KAFKA_BROKERS")},
		Topic:   "my-great-topic",
	})

	defer reader.Close()

	go func() {
		for {
			msg, err := reader.ReadMessage(context.Background())
			if err != nil {
				log.Println("Ошибка:", err)
				continue
			}

			json.Unmarshal(msg.Value, &msgKafka)

			if msgKafka.Stage != 1 {
				continue
			}

			fmt.Println("📨 ПОЛУЧЕНО:", (string(msg.Value)))

			msgKafka.Text = msgKafka.Text + " 123"
			msgKafka.Stage = 2

			payload, errMarshal := json.Marshal(msgKafka)

			if errMarshal != nil {
				fmt.Println("Ошибка", errMarshal)
				continue
			}

			errKafka := writer.WriteMessages(ctx, kafka.Message{
				Value: payload,
			})
			if errKafka != nil {
				fmt.Println("Ошибка", errKafka)
				continue
			}
		}
	}()

	mux := http.NewServeMux()

	http.ListenAndServe(":8080", mux)
}
