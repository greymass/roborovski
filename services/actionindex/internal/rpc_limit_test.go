package internal

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/corereader"
)

type stateReader struct{ corereader.Reader }

func (stateReader) GetStateProps(bool) (uint32, uint32, error) { return 100, 90, nil }

func accountLimitRequest(method, query, body string) *http.Request {
	r := httptest.NewRequest(method, "/account/alice/activity"+query, strings.NewReader(body))
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	return r
}

func TestAccountLimitDefaultsTo20(t *testing.T) {
	req, err := parseAccountRequestWithSuffix(accountLimitRequest(http.MethodGet, "", ""), "/activity")
	if err != nil {
		t.Fatal(err)
	}
	if req.Limit != 20 {
		t.Fatalf("limit %d; want 20", req.Limit)
	}
}

func TestAccountLimitAccepted(t *testing.T) {
	cases := []struct {
		method, query, body string
		want                int64
	}{
		{http.MethodGet, "?limit=1", "", 1},
		{http.MethodGet, "?limit=100", "", 100},
		{http.MethodPost, "", `{"limit":50}`, 50},
		{http.MethodPost, "", `{"limit":"5"}`, 5},
	}
	for _, c := range cases {
		req, err := parseAccountRequestWithSuffix(accountLimitRequest(c.method, c.query, c.body), "/activity")
		if err != nil {
			t.Fatalf("%s %s %s: %v", c.method, c.query, c.body, err)
		}
		if req.Limit != c.want {
			t.Fatalf("%s %s %s: limit %d; want %d", c.method, c.query, c.body, req.Limit, c.want)
		}
	}
}

func TestAccountLimitRejected(t *testing.T) {
	cases := []struct{ method, query, body string }{
		{http.MethodGet, "?limit=0", ""},
		{http.MethodGet, "?limit=-1", ""},
		{http.MethodGet, "?limit=101", ""},
		{http.MethodGet, "?limit=1000", ""},
		{http.MethodGet, "?limit=abc", ""},
		{http.MethodGet, "?limit=2.5", ""},
		{http.MethodGet, "?limit=", ""},
		{http.MethodGet, "?limit=5&limit=6", ""},
		{http.MethodPost, "", `{"limit":2.5}`},
		{http.MethodPost, "", `{"limit":""}`},
		{http.MethodPost, "", `{"limit":null}`},
		{http.MethodPost, "", `{"limit":101}`},
	}
	for _, c := range cases {
		_, err := parseAccountRequestWithSuffix(accountLimitRequest(c.method, c.query, c.body), "/activity")
		if !errors.Is(err, errInvalidLimit) {
			t.Fatalf("%s %s %s: err %v; want errInvalidLimit", c.method, c.query, c.body, err)
		}
	}
}

func TestAccountEndpointsAnswerInvalidLimit(t *testing.T) {
	for _, suffix := range []string{"/activity", "/usage", "/log"} {
		r := httptest.NewRequest(http.MethodGet, "/account/alice"+suffix+"?limit=101", nil)
		rec := httptest.NewRecorder()
		_, ok := newAccountQuery(&Config{}, liveIndexer{}, stateReader{}, nil, rec, r, suffix, "test")
		if ok {
			t.Fatalf("%s: query accepted limit=101", suffix)
		}
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"invalid_limit"`) {
			t.Fatalf("%s: status %d body %s; want 400 invalid_limit", suffix, rec.Code, rec.Body)
		}
	}
}

func getActionsOffsetRequest(method, query, body string) *http.Request {
	r := httptest.NewRequest(method, "/v1/history/get_actions"+query, strings.NewReader(body))
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	return r
}

func TestGetActionsOffsetAccepted(t *testing.T) {
	cases := []struct {
		method, query, body string
		want                int64
	}{
		{http.MethodGet, "?account_name=alice", "", -20},
		{http.MethodGet, "?account_name=alice&offset=0", "", 0},
		{http.MethodGet, "?account_name=alice&offset=100", "", 100},
		{http.MethodGet, "?account_name=alice&offset=-100", "", -100},
		{http.MethodPost, "", `{"account_name":"alice","offset":-50}`, -50},
		{http.MethodPost, "", `{"account_name":"alice","offset":"-50"}`, -50},
	}
	for _, c := range cases {
		req, err := parseGetActionsRequest(getActionsOffsetRequest(c.method, c.query, c.body))
		if err != nil {
			t.Fatalf("%s %s %s: %v", c.method, c.query, c.body, err)
		}
		if req.Offset != c.want {
			t.Fatalf("%s %s %s: offset %d; want %d", c.method, c.query, c.body, req.Offset, c.want)
		}
	}
}

func TestGetActionsOffsetRejected(t *testing.T) {
	cases := []struct{ method, query, body string }{
		{http.MethodGet, "?account_name=alice&offset=101", ""},
		{http.MethodGet, "?account_name=alice&offset=-101", ""},
		{http.MethodGet, "?account_name=alice&offset=abc", ""},
		{http.MethodGet, "?account_name=alice&offset=", ""},
		{http.MethodPost, "", `{"account_name":"alice","offset":-1000}`},
		{http.MethodPost, "", `{"account_name":"alice","offset":1.5}`},
		{http.MethodPost, "", `{"account_name":"alice","offset":""}`},
	}
	for _, c := range cases {
		_, err := parseGetActionsRequest(getActionsOffsetRequest(c.method, c.query, c.body))
		if !errors.Is(err, errInvalidLimit) {
			t.Fatalf("%s %s %s: err %v; want errInvalidLimit", c.method, c.query, c.body, err)
		}
	}
}

func TestGetActionsPosParsingUnchanged(t *testing.T) {
	req, err := parseGetActionsRequest(getActionsOffsetRequest(http.MethodGet, "?account_name=alice&pos=abc", ""))
	if err != nil {
		t.Fatal(err)
	}
	if req.Pos != -1 {
		t.Fatalf("pos %d; want -1", req.Pos)
	}
}

func TestGetActionsAnswersInvalidLimit(t *testing.T) {
	rec := httptest.NewRecorder()
	HandleGetActions(&Config{}, nil, liveIndexer{}, nil, nil, rec, getActionsOffsetRequest(http.MethodGet, "?account_name=alice&offset=-500", ""))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid_limit") {
		t.Fatalf("status %d body %s; want 400 invalid_limit", rec.Code, rec.Body)
	}
}
