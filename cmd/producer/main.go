// Команда producer публікує завдання на підготовку HLS-потоку в чергу
// video_tasks. Запуск:
//
//	go run ./cmd/producer -file keynote.mp4 -res 1080p -count 5
//	go run ./cmd/producer -raw '{"id":"broken"'   # перевірка DLX
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"media-pipeline/internal/broker"
	"media-pipeline/internal/model"
)

func main() {
	amqpURL := flag.String("amqp", "amqp://guest:guest@localhost:5672/", "URL брокера RabbitMQ")
	filename := flag.String("file", "keynote.mp4", "назва вхідного відеофайлу")
	resolution := flag.String("res", model.Res720p, "цільова роздільність (360p, 480p, 720p, 1080p)")
	count := flag.Int("count", 1, "скільки завдань опублікувати")
	raw := flag.String("raw", "", "опублікувати сире тіло замість VideoTask (для перевірки DLQ)")
	flag.Parse()

	logger := log.New(os.Stdout, "", log.LstdFlags)

	conn, err := amqp.Dial(*amqpURL)
	if err != nil {
		logger.Fatalf("[PRODUCER] Failed to connect to RabbitMQ at %s: %v", *amqpURL, err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		logger.Fatalf("[PRODUCER] Failed to open a channel: %v", err)
	}
	defer ch.Close()

	logger.Printf("[PRODUCER] Connected to RabbitMQ at %s", *amqpURL)
	if err := broker.SetupTopology(ch); err != nil {
		logger.Fatalf("[PRODUCER] Topology setup failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Режим сирого тіла існує лише для демонстрації DLX: у чергу треба
	// покласти те, що worker не зможе розібрати як VideoTask.
	if *raw != "" {
		if err := broker.PublishRaw(ctx, ch, []byte(*raw)); err != nil {
			logger.Fatalf("[PRODUCER] Failed to publish raw payload: %v", err)
		}
		logger.Printf("[PRODUCER] Published raw payload (%d bytes) to %s for DLX test", len(*raw), broker.TaskQueue)
		return
	}

	if !model.ResolutionSupported(*resolution) {
		logger.Fatalf("[PRODUCER] Unsupported resolution %q, allowed: %v", *resolution, model.SupportedResolutions())
	}
	if *count < 1 {
		logger.Fatalf("[PRODUCER] Count must be at least 1, got %d", *count)
	}

	for i := 0; i < *count; i++ {
		task := model.VideoTask{
			ID:         uuid.NewString(),
			Filename:   *filename,
			Resolution: *resolution,
			CreatedAt:  time.Now(),
		}
		if err := broker.PublishTask(ctx, ch, task); err != nil {
			logger.Fatalf("[PRODUCER] Failed to publish task: %v", err)
		}
		logger.Printf("[PRODUCER] Published task ID=%s Filename=%q Resolution=%s",
			task.ID, task.Filename, task.Resolution)
	}

	fmt.Println() // порожній рядок, щоб блок логів не зливався з наступним запуском
	logger.Printf("[PRODUCER] %d task(s) queued in %q", *count, broker.TaskQueue)
}
