// Команда server роздає HLS-манифест, сегменти та демонстраційну
// вебсторінку плеєра. Запуск:
//
//	go run ./cmd/server
//	go run ./cmd/server -addr :8080 -hls ./hls -static ./static
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"media-pipeline/internal/media"
)

func main() {
	addr := flag.String("addr", ":8080", "адреса та порт HTTP-сервера")
	hlsDir := flag.String("hls", "./hls", "каталог із HLS-манифестом і сегментами")
	staticDir := flag.String("static", "./static", "каталог зі статичною сторінкою плеєра")
	flag.Parse()

	logger := log.New(os.Stdout, "", log.LstdFlags)

	mux := http.NewServeMux()
	// /hls/ обслуговує власний обробник із MIME-типами та CORS,
	// решта шляхів — статичні файли сторінки плеєра.
	mux.Handle("/hls/", media.NewHandler(*hlsDir, logger))
	mux.Handle("/", http.FileServer(http.Dir(*staticDir)))

	server := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	logger.Printf("[SERVER] Media streaming server started on http://localhost%s", *addr)
	logger.Printf("[SERVER] HLS manifest: http://localhost%s/hls/playlist.m3u8", *addr)
	logger.Printf("[SERVER] Web player:   http://localhost%s/", *addr)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe()
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	select {
	case <-stop:
		logger.Println("[SERVER] Shutdown signal received, draining connections...")
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			logger.Fatalf("[SERVER] HTTP server failed: %v", err)
		}
	}

	// Shutdown дає активним завантаженням сегментів завершитися, замість
	// того щоб обірвати з'єднання посеред передачі файлу.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		logger.Printf("[SERVER] Graceful shutdown failed: %v", err)
	}

	logger.Println("[SERVER] Media streaming server stopped")
}
