package worker

import (
	"bytes"
	"context"
	"log"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"media-pipeline/internal/model"
)

// recordingAcknowledger підміняє AMQP-канал: замість мережі фіксує,
// який саме метод підтвердження викликав Processor.
type recordingAcknowledger struct {
	acks     int
	nacks    int
	requeues bool
}

func (a *recordingAcknowledger) Ack(_ uint64, _ bool) error { a.acks++; return nil }
func (a *recordingAcknowledger) Nack(_ uint64, _, requeue bool) error {
	a.nacks++
	a.requeues = a.requeues || requeue
	return nil
}
func (a *recordingAcknowledger) Reject(_ uint64, _ bool) error { return nil }

func deliveryWith(body []byte) (amqp.Delivery, *recordingAcknowledger) {
	acker := &recordingAcknowledger{}
	return amqp.Delivery{Acknowledger: acker, Body: body}, acker
}

func TestHandleAcksValidTask(t *testing.T) {
	var logs bytes.Buffer
	p := NewProcessor(log.New(&logs, "", 0), 0)

	task := model.VideoTask{
		ID:         "8e41bf12-9c12-4c8e-9a43-1c9c9a4f0001",
		Filename:   "keynote.mp4",
		Resolution: model.Res1080p,
		CreatedAt:  time.Now(),
	}
	body := []byte(`{"id":"` + task.ID + `","filename":"keynote.mp4","resolution":"1080p"}`)

	delivery, acker := deliveryWith(body)
	p.Handle(delivery, 1)

	if acker.acks != 1 || acker.nacks != 0 {
		t.Fatalf("очікували один ACK і жодного NACK, отримали ACK=%d NACK=%d", acker.acks, acker.nacks)
	}
	if !bytes.Contains(logs.Bytes(), []byte("ID="+task.ID)) {
		t.Fatalf("у логах немає ідентифікатора задачі: %s", logs.String())
	}
}

func TestHandleSendsMalformedJSONToDLQ(t *testing.T) {
	p := NewProcessor(log.New(&bytes.Buffer{}, "", 0), 0)

	delivery, acker := deliveryWith([]byte(`{"id":"broken","filename":`))
	p.Handle(delivery, 2)

	if acker.nacks != 1 || acker.acks != 0 {
		t.Fatalf("очікували NACK без ACK, отримали ACK=%d NACK=%d", acker.acks, acker.nacks)
	}
	if acker.requeues {
		t.Fatal("пошкоджене повідомлення не повинно повертатися в чергу (requeue=false)")
	}
}

func TestHandleRejectsUnsupportedResolution(t *testing.T) {
	cases := []string{
		`{"id":"a1","filename":"clip.mp4","resolution":"2160p"}`,
		`{"id":"a2","filename":"clip.mp4","resolution":""}`,
		`{"id":"","filename":"clip.mp4","resolution":"720p"}`,
		`{"id":"a3","filename":"   ","resolution":"720p"}`,
	}

	for _, body := range cases {
		delivery, acker := deliveryWith([]byte(body))
		NewProcessor(log.New(&bytes.Buffer{}, "", 0), 0).Handle(delivery, 3)

		if acker.nacks != 1 || acker.acks != 0 {
			t.Errorf("для %s очікували NACK, отримали ACK=%d NACK=%d", body, acker.acks, acker.nacks)
		}
	}
}

func TestHandleWaitsBeforeAck(t *testing.T) {
	p := NewProcessor(log.New(&bytes.Buffer{}, "", 0), 40*time.Millisecond)
	delivery, acker := deliveryWith([]byte(`{"id":"t1","filename":"a.mp4","resolution":"720p"}`))

	start := time.Now()
	p.Handle(delivery, 1)
	elapsed := time.Since(start)

	if acker.acks != 1 {
		t.Fatal("завдання повинно бути підтверджене")
	}
	if elapsed < 40*time.Millisecond {
		t.Fatalf("ACK стався до завершення імітації обробки: %s", elapsed)
	}
}

// TestPoolStopsOnContextCancel перевіряє graceful shutdown: після скасування
// контексту всі горутини пулу завершуються, навіть якщо канал доставки
// залишається відкритим.
func TestPoolStopsOnContextCancel(t *testing.T) {
	logger := log.New(&bytes.Buffer{}, "", 0)
	pool := NewPool(3, NewProcessor(logger, time.Millisecond), logger)

	deliveries := make(chan amqp.Delivery)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		pool.Run(ctx, deliveries)
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("пул не зупинився після скасування контексту")
	}
}
