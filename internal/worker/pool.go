// Package worker реалізує пул горутин, що конкурентно обробляють
// повідомлення з черги, та логіку підтвердження доставки.
package worker

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"media-pipeline/internal/model"
)

// Processor виконує одну задачу: розбір JSON, валідацію, імітацію
// транскодування та Ack/Nack. Він не знає про AMQP-канал — лише про
// інтерфейс Acknowledger усередині amqp.Delivery, тому його легко тестувати.
type Processor struct {
	logger   *log.Logger
	workTime time.Duration
}

// NewProcessor створює обробник. workTime — скільки «триває» транскодування.
func NewProcessor(logger *log.Logger, workTime time.Duration) *Processor {
	return &Processor{logger: logger, workTime: workTime}
}

// Handle обробляє одну доставку. Повертає нічого: результат видно з логів
// і з того, який метод підтвердження було викликано.
//
// requeue=false у Nack — принципове рішення: пошкоджене повідомлення
// не стане валідним від повторної спроби, тому воно йде в DLQ, а не
// повертається на початок черги (інакше воркер зациклився б на ньому).
func (p *Processor) Handle(delivery amqp.Delivery, workerID int) {
	var task model.VideoTask
	if err := json.Unmarshal(delivery.Body, &task); err != nil {
		p.logger.Printf("[WORKER-%d] [ERROR] Unmarshaling failed: %v -> Sending NACK (requeue=false) to DLX", workerID, err)
		p.reject(delivery, workerID)
		return
	}

	p.logger.Printf("[WORKER-%d] Received task ID=%s Filename=%q Res=%s", workerID, task.ID, task.Filename, task.Resolution)

	if err := task.Validate(); err != nil {
		p.logger.Printf("[WORKER-%d] [ERROR] Invalid task: %v -> Sending NACK (requeue=false) to DLX", workerID, err)
		p.reject(delivery, workerID)
		return
	}

	// Імітація ресурсомісткої обробки відео. Саме цей Sleep тримає
	// горутину зайнятою, тому й потрібен обмежений prefetch.
	time.Sleep(p.workTime)

	if err := delivery.Ack(false); err != nil {
		p.logger.Printf("[WORKER-%d] [ERROR] ACK failed for task ID=%s: %v", workerID, task.ID, err)
		return
	}
	p.logger.Printf("[WORKER-%d] [DONE] Task ID=%s processed successfully -> Sending ACK", workerID, task.ID)
}

// reject відправляє повідомлення в DLX. Помилку Nack логуємо, але не
// панікуємо: якщо канал уже закритий, брокер поверне повідомлення в чергу
// самостійно після відновлення з'єднання.
func (p *Processor) reject(delivery amqp.Delivery, workerID int) {
	if err := delivery.Nack(false, false); err != nil {
		p.logger.Printf("[WORKER-%d] [ERROR] NACK failed: %v", workerID, err)
	}
}

// Pool — фіксований набір горутин, що читають зі спільного каналу доставки.
// Фіксований розмір обраний навмисно: кількість одночасних транскодувань
// обмежена ресурсами машини, і нові горутини на кожне повідомлення цього
// обмеження не дають.
type Pool struct {
	size      int
	processor *Processor
	logger    *log.Logger
}

// NewPool створює пул із size воркерів.
func NewPool(size int, processor *Processor, logger *log.Logger) *Pool {
	if size < 1 {
		size = 1
	}
	return &Pool{size: size, processor: processor, logger: logger}
}

// Run запускає воркери й блокується, доки всі вони не завершаться.
// Зупинка — через ctx: нові повідомлення з каналу вже не беруться,
// а поточна обробка добігає кінця й підтверджується.
func (p *Pool) Run(ctx context.Context, deliveries <-chan amqp.Delivery) {
	var wg sync.WaitGroup

	for id := 1; id <= p.size; id++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					p.logger.Printf("[WORKER-%d] Stopping (context canceled)", workerID)
					return
				case delivery, ok := <-deliveries:
					if !ok {
						return
					}
					p.processor.Handle(delivery, workerID)
				}
			}
		}(id)
	}

	wg.Wait()
}
