// Package model описує повідомлення, якими обмінюються producer і worker.
// Пакет навмисно не знає ні про AMQP, ні про HTTP: його можна перевикористати
// в іншому транспорті (наприклад, у REST-API завантаження відео).
package model

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Цільові роздільні здатності, які підтримує конвеєр.
const (
	Res360p  = "360p"
	Res480p  = "480p"
	Res720p  = "720p"
	Res1080p = "1080p"
)

// supportedResolutions — саме whitelist, а не перевірка формату рядка:
// "2160p" синтаксично правильний, але конвеєр його не обробляє, тому таке
// завдання має потрапити до DLQ, а не зависнути в роботі.
var supportedResolutions = []string{Res360p, Res480p, Res720p, Res1080p}

// VideoTask — завдання на підготовку HLS-потоку з одного вихідного файлу.
type VideoTask struct {
	ID         string    `json:"id"`
	Filename   string    `json:"filename"`
	Resolution string    `json:"resolution"`
	CreatedAt  time.Time `json:"created_at"`
}

// Validate перевіряє, чи можна віддавати завдання в обробку.
func (t VideoTask) Validate() error {
	if t.ID == "" {
		return errors.New("task id is empty")
	}
	if strings.TrimSpace(t.Filename) == "" {
		return errors.New("filename is empty")
	}
	if !ResolutionSupported(t.Resolution) {
		return fmt.Errorf("unsupported resolution %q, allowed: %s",
			t.Resolution, strings.Join(supportedResolutions, ", "))
	}
	return nil
}

// ResolutionSupported повертає true, якщо роздільність є в переліку.
// Окрема функція потрібна продюсеру, щоб відхиляти завдання ще до публікації.
func ResolutionSupported(res string) bool {
	for _, supported := range supportedResolutions {
		if res == supported {
			return true
		}
	}
	return false
}

// SupportedResolutions повертає копію переліку — для довідки в -help і логах.
func SupportedResolutions() []string {
	return append([]string(nil), supportedResolutions...)
}
