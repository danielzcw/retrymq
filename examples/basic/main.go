package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/retrymq/retrymq"
)

func main() {
	brokers := []string{"localhost:9092"}

	consumer := retrymq.NewConsumer(brokers, "my-group", "orders")
	consumer.Use(retrymq.Trace())
	consumer.Use(retrymq.DefaultRetry())

	consumer.Handle(func(ctx context.Context, msg *retrymq.Message) error {
		fmt.Printf("[trace=%s retry=%d] processing: %s\n",
			msg.TraceID, msg.RetryCount, string(msg.Value))

		// Your business logic here.
		// Return an error to trigger retry; return nil on success.
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		log.Println("shutting down...")
		consumer.Stop()
		cancel()
	}()

	log.Println("starting consumer...")
	if err := consumer.Start(ctx); err != nil {
		log.Fatalf("consumer error: %v", err)
	}
}
