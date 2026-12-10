// Package broker містить топологію RabbitMQ та публікацію завдань.
// Топологія описана в одному місці, щоб producer і worker оголошували
// однакові черги з однаковими аргументами: RabbitMQ вважає спробу
// переоголосити чергу з іншими аргументами помилкою PRECONDITION_FAILED.
package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"media-pipeline/internal/model"
)

// Імена AMQP-об'єктів. Винесені в константи, бо на них зав'язані і код,
// і скриншоти в звіті, і команди перевірки через rabbitmqctl.
const (
	TaskQueue            = "video_tasks"
	DeadLetterExchange   = "tasks_dlx"
	DeadLetterQueue      = "video_tasks_dlq"
	DeadLetterRoutingKey = "dead_letter"
)

// SetupTopology оголошує DLX, DLQ, робочу чергу та зв'язки між ними.
// Функція ідемпотентна: повторний виклик з тими самими аргументами
// нічого не змінює, тому її викликають і producer, і worker.
func SetupTopology(ch *amqp.Channel) error {
	// 1. Обмінник для відхилених повідомлень. direct, бо маршрут один.
	if err := ch.ExchangeDeclare(
		DeadLetterExchange, "direct", true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare exchange %s: %w", DeadLetterExchange, err)
	}

	// 2. Черга помилок. Durable — щоб вона пережила перезапуск брокера.
	if _, err := ch.QueueDeclare(
		DeadLetterQueue, true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare queue %s: %w", DeadLetterQueue, err)
	}

	// 3. Binding: саме routing key вирішує, яка черга отримає повідомлення.
	if err := ch.QueueBind(
		DeadLetterQueue, DeadLetterRoutingKey, DeadLetterExchange, false, nil,
	); err != nil {
		return fmt.Errorf("bind %s to %s: %w", DeadLetterQueue, DeadLetterExchange, err)
	}

	// 4. Робоча черга. Саме ці два аргументи перетворюють Nack(requeue=false)
	// на публікацію в DLX; без них повідомлення просто зникло б.
	args := amqp.Table{
		"x-dead-letter-exchange":    DeadLetterExchange,
		"x-dead-letter-routing-key": DeadLetterRoutingKey,
	}
	if _, err := ch.QueueDeclare(
		TaskQueue, true, false, false, false, args,
	); err != nil {
		return fmt.Errorf("declare queue %s: %w", TaskQueue, err)
	}

	return nil
}

// PublishTask серіалізує завдання та публікує його в робочу чергу.
// Публікація йде в default exchange (ім'я ""), де routing key збігається
// з іменем черги — цього достатньо, бо маршрутизація нам не потрібна.
func PublishTask(ctx context.Context, ch *amqp.Channel, task model.VideoTask) error {
	body, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("marshal task: %w", err)
	}

	if err := ch.PublishWithContext(ctx, "", TaskQueue, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent, // повідомлення переживе перезапуск брокера
		MessageId:    task.ID,
		Timestamp:    time.Now(),
		Body:         body,
	}); err != nil {
		return fmt.Errorf("publish task %s: %w", task.ID, err)
	}

	return nil
}

// PublishRaw публікує довільне тіло без JSON-серіалізації — потрібно для
// перевірки DLX: саме так у чергу потрапляє повідомлення, яке worker
// не зможе розібрати.
func PublishRaw(ctx context.Context, ch *amqp.Channel, body []byte) error {
	return ch.PublishWithContext(ctx, "", TaskQueue, false, false, amqp.Publishing{
		ContentType:  "text/plain",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
}
