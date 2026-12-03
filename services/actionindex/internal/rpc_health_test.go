package internal

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

type healthIndexer struct {
	ActionIndexer
	bulk    bool
	readErr error
}

func (h *healthIndexer) IsBulkMode() bool { return h.bulk }

func (h *healthIndexer) GetPropertiesFromDB() (uint32, uint32, error) { return 0, 0, h.readErr }

func TestHandleHealth(t *testing.T) {
	cases := []struct {
		name string
		idx  *healthIndexer
		want int
	}{
		{"live", &healthIndexer{}, http.StatusOK},
		{"bulk sync", &healthIndexer{bulk: true}, http.StatusServiceUnavailable},
		{"store read fails", &healthIndexer{readErr: errors.New("io")}, http.StatusServiceUnavailable},
	}
	for _, tc := range cases {
		rec := httptest.NewRecorder()
		HandleHealth(tc.idx, rec)
		if rec.Code != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, rec.Code, tc.want)
		}
	}
}
