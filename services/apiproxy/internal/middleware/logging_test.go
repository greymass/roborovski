package middleware

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/greymass/roborovski/libraries/logger"
)

func TestLoggingMiddlewareLogFileAndFilter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "apiproxy.log")
	if err := logger.SetLogFile(path); err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	defer logger.SetCategoryFilter(nil)

	handler := LoggingMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte("ok"))
	}))
	req := httptest.NewRequest(http.MethodPost, "/account?limit=1", nil)
	req.RemoteAddr = "192.0.2.1:4000"
	logger.SetCategoryFilter([]string{"http"})
	handler.ServeHTTP(httptest.NewRecorder(), req)

	logger.SetCategoryFilter([]string{"proxy"})
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/filtered", nil))

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := regexp.MustCompile(`^.* http +192\.0\.2\.1 POST /account - 201 - [0-9]+ms - 2 bytes\n$`)
	if !want.Match(got) {
		t.Errorf("expected one HTTP request line in log file, got %q", got)
	}
}
