package main

import (
	"calorie-backend/cors"
	createkafkatopic "calorie-backend/create-kafka-topic"
	"calorie-backend/endpoint"
	"context"
	"database/sql"
	"fmt"
	"log"
	"net/http"
	"os"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"

	_ "github.com/lib/pq"
)

var writer *kafka.Writer

func main() {
	host := os.Getenv("DB_HOST")
	user := os.Getenv("DB_USER")
	password := os.Getenv("DB_PASSWORD")
	dbname := os.Getenv("DB_NAME")
	kafkaBroker := os.Getenv("KAFKA_BROKERS")
	topicName := "my-great-topic"
	var db *sql.DB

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

	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("🔥 Сервер запущен и работает"))
	})

	errorKafka := createkafkatopic.CreateKafkaTopic(
		kafkaBroker,
		topicName,
		6,
		1,
	)

	if errorKafka != nil {
		fmt.Println("kafka topic error", errorKafka)
	} else {
		fmt.Println("Kafka topic create:", topicName)
	}

	writer = kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{os.Getenv("KAFKA_BROKERS")},
		Topic:   topicName,
	})

	defer writer.Close()

	mux.Handle("/trigger", cors.WithCORS(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.Println("starting server on :8091")
		endpoint.Endpoint(w, r, ctx, writer)
	})))

	http.ListenAndServe(":8080", mux)
}
