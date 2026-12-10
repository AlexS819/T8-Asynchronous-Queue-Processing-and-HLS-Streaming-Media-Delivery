package media

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// newTestHandler створює тимчасовий каталог із двома файлами та обробник
// над ним. Каталог справжній, бо перевіряємо і заголовки, і роботу з диском.
func newTestHandler(t *testing.T) *Handler {
	t.Helper()

	dir := t.TempDir()
	files := map[string]string{
		"playlist.m3u8":  "#EXTM3U\n#EXT-X-VERSION:3\nsegment_000.ts\n",
		"segment_000.ts": "fake-transport-stream-bytes",
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatalf("не вдалося створити %s: %v", name, err)
		}
	}
	return NewHandler(dir, log.New(&bytes.Buffer{}, "", 0))
}

func doRequest(t *testing.T, h http.Handler, method, target string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(method, target, nil)
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestPlaylistHeaders(t *testing.T) {
	rec := doRequest(t, newTestHandler(t), http.MethodGet, "/hls/playlist.m3u8", nil)

	if rec.Code != http.StatusOK {
		t.Fatalf("очікували 200, отримали %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/vnd.apple.mpegurl" {
		t.Fatalf("Content-Type плейлиста: %q", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-cache" {
		t.Fatalf("Cache-Control плейлиста: %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("CORS-заголовок: %q", got)
	}
}

func TestSegmentIsCachedForHour(t *testing.T) {
	rec := doRequest(t, newTestHandler(t), http.MethodGet, "/hls/segment_000.ts", nil)

	if got := rec.Header().Get("Content-Type"); got != "video/MP2T" {
		t.Fatalf("Content-Type сегмента: %q", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "max-age=3600" {
		t.Fatalf("Cache-Control сегмента: %q", got)
	}
	if rec.Body.String() != "fake-transport-stream-bytes" {
		t.Fatalf("тіло сегмента змінене: %q", rec.Body.String())
	}
}

func TestHeadRequestReturnsHeadersWithoutBody(t *testing.T) {
	// curl -I надсилає HEAD: заголовки мусять бути ті самі, тіла — немає.
	rec := doRequest(t, newTestHandler(t), http.MethodHead, "/hls/playlist.m3u8", nil)

	if rec.Code != http.StatusOK {
		t.Fatalf("очікували 200, отримали %d", rec.Code)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("HEAD не повинен повертати тіло, отримали %d байт", rec.Body.Len())
	}
}

func TestRangeRequestForVLC(t *testing.T) {
	// VLC під час перемотування запитує частину файлу діапазоном байтів.
	rec := doRequest(t, newTestHandler(t), http.MethodGet, "/hls/segment_000.ts",
		map[string]string{"Range": "bytes=0-3"})

	if rec.Code != http.StatusPartialContent {
		t.Fatalf("очікували 206 Partial Content, отримали %d", rec.Code)
	}
	if rec.Body.String() != "fake" {
		t.Fatalf("очікували перші 4 байти, отримали %q", rec.Body.String())
	}
}

func TestTraversalAndMissingFilesReturn404(t *testing.T) {
	handler := newTestHandler(t)

	for _, target := range []string{
		"/hls/../go.mod",
		"/hls/../../Windows/win.ini",
		"/hls/segment_999.ts",
		"/hls/",
	} {
		rec := doRequest(t, handler, http.MethodGet, target, nil)
		if rec.Code != http.StatusNotFound {
			t.Errorf("%s: очікували 404, отримали %d", target, rec.Code)
		}
	}
}

func TestPostIsNotAllowed(t *testing.T) {
	rec := doRequest(t, newTestHandler(t), http.MethodPost, "/hls/playlist.m3u8", nil)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("очікували 405, отримали %d", rec.Code)
	}
}

func TestLogLineContainsBytesAndType(t *testing.T) {
	var logs bytes.Buffer
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "segment_000.ts"), []byte("12345"), 0o644); err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(dir, log.New(&logs, "", 0))

	doRequest(t, handler, http.MethodGet, "/hls/segment_000.ts", nil)

	line := logs.String()
	if !strings.Contains(line, "[HTTP] GET /hls/segment_000.ts 200 OK") ||
		!strings.Contains(line, "[Bytes: 5]") {
		t.Fatalf("неочікуваний рядок логу: %q", line)
	}
}
