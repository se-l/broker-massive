package main

import (
	"context"
	"fmt"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	url := os.Getenv("AMQP_URL")
	fmt.Println("state:", os.Getenv("AMQP_URL_STATE"))
	conn, err := amqp.Dial(url)
	if err != nil {
		fmt.Println("dial:", err)
		os.Exit(1)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		fmt.Println("channel:", err)
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = ch.PublishWithContext(ctx, "massive.snapshots", "probe.ping", false, false,
		amqp.Publishing{ContentType: "text/plain", Body: []byte("ping")})
	fmt.Println("publish err:", err)
}
