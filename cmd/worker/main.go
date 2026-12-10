// Команда worker споживає завдання з черги video_tasks пулом горутин.
// Запуск:
//
//	go run ./cmd/worker
//	go run ./cmd/worker -workers 3 -prefetch 3 -work-time 1s
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"media-pipeline/internal/broker"
	"media-pipeline/internal/worker"
)

// consumerTag фіксований: за ним worker скасовує підписку під час зупинки.
const consumerTag = "media-pipeline-worker"

func main() {
	amqpURL := flag.String("amqp", "amqp://guest:guest@localhost:5672/", "URL брокера RabbitMQ")
	workers := flag.Int("workers", 3, "кількість горутин у пулі")
	prefetch := flag.Int("prefetch", 3, "QoS prefetch — максимум незавершених доставок")
	workTime := flag.Duration("work-time", time.Second, "імітована тривалість обробки одного завдання")
	flag.Parse()

	logger := log.New(os.Stdout, "", log.LstdFlags)

	logger.Printf("[WORKER] Connecting to RabbitMQ at %s...", *amqpURL)
	conn, err := amqp.Dial(*amqpURL)
	if err != nil {
		logger.Fatalf("[WORKER] Failed to connect to RabbitMQ: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		logger.Fatalf("[WORKER] Failed to open a channel: %v", err)
	}
	defer ch.Close()

	logger.Printf("[WORKER] Successfully connected. Declaring queues and DLX binding...")
	if err := broker.SetupTopology(ch); err != nil {
		logger.Fatalf("[WORKER] Topology setup failed: %v", err)
	}

	// Prefetch — це не «розмір пачки», а стеля непідтверджених доставок.
	// Без нього брокер віддає воркеру всю чергу одразу, і повідомлення
	// «розчиняються» в пам'яті процесу, який ще не встигає їх обробляти.
	if err := ch.Qos(*prefetch, 0, false); err != nil {
		logger.Fatalf("[WORKER] Failed to set QoS: %v", err)
	}

	logger.Printf("[WORKER] Starting Worker Pool with %d concurrent goroutines (QoS Prefetch=%d)...",
		*workers, *prefetch)

	// autoAck=false — обов'язково: підтвердження надсилає Processor.Handle
	// лише після успішної обробки.
	deliveries, err := ch.Consume(
		broker.TaskQueue, consumerTag,
		false, false, false, false, nil,
	)
	if err != nil {
		logger.Fatalf("[WORKER] Failed to start consuming: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	pool := worker.NewPool(*workers, worker.NewProcessor(logger, *workTime), logger)

	poolDone := make(chan struct{})
	go func() {
		pool.Run(ctx, deliveries)
		close(poolDone)
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	select {
	case <-stop:
		logger.Println("[WORKER] Shutdown signal received, canceling consumer...")
		// Спершу зупиняємо надходження нових доставок, потім повідомляємо
		// пул, що нових завдань не буде. Активні Handle() при цьому
		// добігають кінця і встигають надіслати ACK.
		if err := ch.Cancel(consumerTag, false); err != nil {
			logger.Printf("[WORKER] Failed to cancel consumer: %v", err)
		}
		cancel()
	case <-poolDone:
		// Канал закрився сам — зазвичай це означає втрату з'єднання з брокером.
		logger.Println("[WORKER] Delivery channel closed, shutting down...")
		cancel()
	}

	<-poolDone
	logger.Println("[WORKER] Worker pool stopped, connection closed")
}
