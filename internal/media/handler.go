// Package media віддає HLS-манифести та сегменти з потрібними заголовками.
// Це єдине місце, де вирішується Content-Type: стандартний http.FileServer
// на Windows віддає .m3u8 як application/octet-stream, і браузерний плеєр
// такий потік не приймає.
package media

import (
	"log"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// contentTypes — таблиця, а не mime.TypeByExtension: по-перше, .ts на Windows
// не зареєстрований, по-друге, специфікація HLS вимагає конкретних значень,
// а не будь-якого схожого.
var contentTypes = map[string]string{
	".m3u8": "application/vnd.apple.mpegurl",
	".ts":   "video/MP2T",
	".m4s":  "video/iso.segment",
	".mp4":  "video/mp4",
}

// Handler роздає файли з каталогу HLS. Окремий тип, а не http.FileServer,
// бо потрібні власні заголовки, CORS і журнал запитів.
type Handler struct {
	root   string
	logger *log.Logger
}

// NewHandler створює обробник для каталогу root (наприклад, "./hls").
func NewHandler(root string, logger *log.Logger) *Handler {
	return &Handler{root: root, logger: logger}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Шлях усередині каталогу HLS: /hls/segment_000.ts -> segment_000.ts.
	name := strings.TrimPrefix(r.URL.Path, "/hls/")
	if name == "" || strings.HasSuffix(name, "/") {
		http.NotFound(w, r)
		return
	}

	// path.Clean із провідним "/" згортає ".." ще до звернення до диска,
	// тому /hls/../../go.mod не може вийти за межі каталогу.
	relative := path.Clean("/" + name)
	fullPath := filepath.Join(h.root, filepath.FromSlash(relative))
	if !strings.HasPrefix(fullPath, filepath.Clean(h.root)+string(os.PathSeparator)) {
		http.NotFound(w, r)
		return
	}

	file, err := os.Open(fullPath)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil || info.IsDir() {
		http.NotFound(w, r)
		return
	}

	ext := strings.ToLower(filepath.Ext(fullPath))
	if contentType, ok := contentTypes[ext]; ok {
		w.Header().Set("Content-Type", contentType)
	}

	// CORS потрібен, якщо сторінку відкрито з іншого порту або з file://.
	w.Header().Set("Access-Control-Allow-Origin", "*")

	// Маніфест змінюється під час живої трансляції, тому його не кешуємо.
	// Сегменти ж незмінні: їхній вміст ніколи не переписується, тому
	// довге кешування безпечне і зменшує навантаження на сервер.
	if ext == ".m3u8" {
		w.Header().Set("Cache-Control", "no-cache")
	} else {
		w.Header().Set("Cache-Control", "max-age=3600")
	}

	recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	http.ServeContent(recorder, r, info.Name(), info.ModTime(), file)

	h.logger.Printf("[HTTP] %s %s %d %s Content-Type: %s [Bytes: %d]",
		r.Method, r.URL.Path, recorder.status, http.StatusText(recorder.status),
		recorder.Header().Get("Content-Type"), recorder.bytes)
}

// statusRecorder запам'ятовує статус і кількість відданих байтів для логу.
// ServeContent сам викликає WriteHeader, тому без обгортки статус не видно.
type statusRecorder struct {
	http.ResponseWriter
	status      int
	bytes       int64
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.wroteHeader {
		return
	}
	r.status = code
	r.wroteHeader = true
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(data []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	n, err := r.ResponseWriter.Write(data)
	r.bytes += int64(n)
	return n, err
}
