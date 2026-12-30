package coresource

import (
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// The expected signatures are the ones AWS publishes in "Signature Calculations for the Authorization Header".
func TestSignatureMatchesPublishedExamples(t *testing.T) {
	t.Parallel()
	target := &s3Target{
		region: "us-east-1", keyID: "AKIAIOSFODNN7EXAMPLE", secret: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		now: func() time.Time { return time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC) },
	}
	for _, c := range []struct{ address, ranged, want string }{
		{"/test.txt", "bytes=0-9", "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"},
		{"/?lifecycle", "", "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"},
		{"/?max-keys=2&prefix=J", "", "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"},
	} {
		req, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com"+c.address, nil)
		check(t, err)
		if c.ranged != "" {
			req.Header.Set("Range", c.ranged)
		}
		target.sign(req, emptyHash)
		if got := req.Header.Get("Authorization"); !strings.HasSuffix(got, "Signature="+c.want) {
			t.Fatalf("%s: %s", c.address, got)
		}
	}
}

// fakeS3 keeps objects in memory and refuses what a storage host refuses.
type fakeS3 struct {
	t       *testing.T
	mu      sync.Mutex
	objects map[string][]byte
	headers map[string]http.Header
	uploads map[string]map[int][]byte
	fail    func(r *http.Request) int
	active  int
	most    int
	next    int
}

func newFakeS3(t *testing.T) (*fakeS3, *httptest.Server) {
	f := &fakeS3{t: t, objects: map[string][]byte{}, headers: map[string]http.Header{}, uploads: map[string]map[int][]byte{}}
	web := httptest.NewServer(f)
	t.Cleanup(web.Close)
	return f, web
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/bucket"), "/")
	q := r.URL.Query()
	id := q.Get("uploadId")
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("Authorization") == "" { // the public address
		data, ok := f.objects[key]
		if !ok {
			http.Error(w, "missing", http.StatusNotFound)
			return
		}
		http.ServeContent(w, r, "", time.Time{}, strings.NewReader(string(data)))
		return
	}
	if sum := sha256.Sum256(body); r.Header.Get("X-Amz-Content-Sha256") != hex.EncodeToString(sum[:]) {
		http.Error(w, "<Error><Code>XAmzContentSHA256Mismatch</Code></Error>", http.StatusBadRequest)
		return
	}
	if f.fail != nil {
		if status := f.fail(r); status != 0 {
			http.Error(w, "<Error><Code>Refused</Code><Message>as the test asked</Message></Error>", status)
			return
		}
	}
	switch {
	case r.Method == http.MethodGet && q.Has("uploads"):
		type item struct{ Key, UploadId string }
		var list struct {
			XMLName xml.Name `xml:"ListMultipartUploadsResult"`
			Upload  []item
		}
		for u := range f.uploads {
			name, _, _ := strings.Cut(u, "|")
			if strings.HasPrefix(name, q.Get("prefix")) {
				list.Upload = append(list.Upload, item{name, u})
			}
		}
		xml.NewEncoder(w).Encode(list)
	case r.Method == http.MethodPost && q.Has("uploads"):
		f.next++
		id = fmt.Sprintf("%s|%d", key, f.next)
		f.uploads[id] = map[int][]byte{}
		f.headers[key] = r.Header.Clone()
		fmt.Fprintf(w, "<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>", id)
	case r.Method == http.MethodPut && id != "":
		n, _ := strconv.Atoi(q.Get("partNumber"))
		if f.uploads[id] == nil {
			http.Error(w, "<Error><Code>NoSuchUpload</Code></Error>", http.StatusNotFound)
			return
		}
		f.uploads[id][n] = body
		f.active++
		f.most = max(f.most, f.active)
		f.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		f.mu.Lock()
		f.active--
		w.Header().Set("ETag", fmt.Sprintf(`"%x"`, md5.Sum(body)))
	case r.Method == http.MethodPost && id != "":
		var done struct{ Part []s3Part }
		if err := xml.Unmarshal(body, &done); err != nil {
			f.t.Error(err)
		}
		var whole []byte
		for i, p := range done.Part {
			data := f.uploads[id][p.PartNumber]
			if p.PartNumber != i+1 || p.ETag != fmt.Sprintf(`"%x"`, md5.Sum(data)) {
				http.Error(w, "<Error><Code>InvalidPart</Code></Error>", http.StatusBadRequest)
				return
			}
			whole = append(whole, data...)
		}
		delete(f.uploads, id)
		f.objects[key] = whole
		fmt.Fprint(w, "<CompleteMultipartUploadResult/>")
	case r.Method == http.MethodDelete && id != "":
		delete(f.uploads, id)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut:
		f.objects[key] = body
		f.headers[key] = r.Header.Clone()
	case r.Method == http.MethodDelete:
		delete(f.objects, key)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodGet:
		data, ok := f.objects[key]
		if !ok {
			http.Error(w, "<Error><Code>NoSuchKey</Code></Error>", http.StatusNotFound)
			return
		}
		w.Write(data)
	}
}

func (f *fakeS3) keys() (out []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for k := range f.objects {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func settingsFile(t *testing.T, web *httptest.Server, more string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "storage.env")
	text := fmt.Sprintf("# storage\nexport S3_ENDPOINT=%s\nS3_BUCKET=bucket\nS3_REGION='gra'\nS3_KEY_ID=key\nS3_SECRET=\"secret\"\nPUBLIC_URL=%s\n%s\n", web.URL, web.URL, more)
	check(t, os.WriteFile(path, []byte(text), 0600))
	return path
}

func smallParts(o *PublishOptions) { o.partSize = 100_000 }

// The catalog goes to one storage host and the files to another, as with R2 and OVHcloud.
func TestCatalogAndFilesOnTwoHosts(t *testing.T) {
	t.Parallel()
	catalogs, catalogWeb := newFakeS3(t)
	files, fileWeb := newFakeS3(t)
	busy := 0
	files.fail = func(r *http.Request) int {
		if busy++; busy%5 == 0 {
			return http.StatusServiceUnavailable
		}
		return 0
	}
	store := makeStore(t, storeSpec{head: 53500})
	publish := func(o *PublishOptions) {
		smallParts(o)
		o.FilesTarget = settingsFile(t, fileWeb, "S3_ACL=public-read")
	}
	where := settingsFile(t, catalogWeb, "")
	check(t, testPublish(t, store, where, publish))
	sameNames(t, catalogs.keys(), "jungle4/catalog.json")
	sameNames(t, files.keys(), "jungle4/abis/0000050000.tar.zst", "jungle4/archives/0000000001-0000030000.tar.zst", "jungle4/slices/0000030001-0000040000.tar.zst", "jungle4/slices/0000040001-0000050000.tar.zst")
	if files.most < 2 {
		t.Fatal("the parts of a file went up one at a time")
	}
	for key, h := range files.headers {
		if h.Get("X-Amz-Acl") != "public-read" {
			t.Fatalf("%s is not public", key)
		}
	}
	h := catalogs.headers["jungle4/catalog.json"]
	if h.Get("X-Amz-Acl") != "" || h.Get("Cache-Control") != "no-cache" {
		t.Fatalf("catalog headers %v", h)
	}
	core := filepath.Join(t.TempDir(), "core")
	_, err := testRestore(t, core, catalogWeb.URL, nil)
	check(t, err)
	requireStore(t, core, 50000)

	extendStore(t, store, 60100)
	check(t, testPublish(t, store, where, func(o *PublishOptions) {
		publish(o)
		o.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	}))
	check(t, testPublish(t, store, where, func(o *PublishOptions) {
		publish(o)
		o.now = func() time.Time { return time.Now().Add(40 * 24 * time.Hour) }
	}))
	sameNames(t, files.keys(), "jungle4/abis/0000060000.tar.zst", "jungle4/archives/0000000001-0000030000.tar.zst", "jungle4/archives/0000030001-0000060000.tar.zst")
}

func TestRefusedUploadLeavesNoParts(t *testing.T) {
	t.Parallel()
	storage, web := newFakeS3(t)
	storage.fail = func(r *http.Request) int {
		if r.URL.Query().Get("partNumber") == "3" {
			return http.StatusForbidden
		}
		return 0
	}
	store, where := makeStore(t, storeSpec{head: 53500}), settingsFile(t, web, "")
	err := testPublish(t, store, where, smallParts)
	if err == nil || !strings.Contains(err.Error(), "403") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("got %v", err)
	}
	if len(storage.keys()) != 0 || len(storage.uploads) != 0 {
		t.Fatalf("left %v and %d unfinished uploads", storage.keys(), len(storage.uploads))
	}

	// A killed run cannot clean up; the next one does, for its own chain.
	storage.fail = nil
	storage.uploads["jungle4/archives/x|90"] = map[int][]byte{1: {1}}
	storage.uploads["vaulta/archives/x|91"] = map[int][]byte{1: {1}}
	check(t, testPublish(t, store, where, smallParts))
	if len(storage.uploads) != 1 || storage.uploads["vaulta/archives/x|91"] == nil {
		t.Fatalf("unfinished uploads left: %d", len(storage.uploads))
	}
}

func TestUploadLimit(t *testing.T) {
	t.Parallel()
	_, web := newFakeS3(t)
	store := makeStore(t, storeSpec{head: 53500})
	started := time.Now()
	check(t, testPublish(t, store, settingsFile(t, web, ""), func(o *PublishOptions) { smallParts(o); o.UploadLimit = 2_000_000 }))
	// About 2.4 MB goes up, whatever number of connections carries it.
	if took := time.Since(started); took < 900*time.Millisecond {
		t.Fatalf("a limit of 2 MB/s let everything through in %s", took)
	}
}
