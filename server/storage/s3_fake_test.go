package storage

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/xml"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeObject struct {
	body     string
	modified time.Time
}

// fakeS3 is an in-memory bucket that only knows the requests that S3Storage needs
type fakeS3 struct {
	mu       sync.Mutex
	objects  map[string]fakeObject
	requests []string

	pageSize int
	// rawKeys ignores encoding-type
	rawKeys bool
	// unsorted lists the keys in reverse order
	unsorted bool
	// noToken leaves out the continuation token
	noToken bool
	// strictDelete answers 404 if the object to delete is missing
	strictDelete bool
	// intercept answers a request itself if it returns a status other than 0
	intercept func(method, key string) int
}

func newFakeS3(t *testing.T) (*fakeS3, *S3Storage) {
	t.Helper()

	fake := &fakeS3{objects: map[string]fakeObject{}, pageSize: 1000}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)

	s, err := NewS3Storage(context.Background(), S3CredentialsTypeLegacy, "key", "secret", "bucket", 14, "us-east-1", server.URL, false, true, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}

	return fake, s
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/bucket"), "/")

	f.mu.Lock()
	f.requests = append(f.requests, strings.TrimSpace(r.Method+" "+key))
	intercept := f.intercept
	f.mu.Unlock()

	if intercept != nil {
		if status := intercept(r.Method, key); status != 0 {
			fakeS3Error(w, status, "Refused")
			return
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	object, exists := f.objects[key]
	switch {
	case r.Method == http.MethodGet && key == "":
		f.list(w, r.URL.Query())
	case r.Method == http.MethodPut:
		f.objects[key] = fakeObject{body: string(body), modified: time.Now()}
	case r.Method == http.MethodDelete && (exists || !f.strictDelete):
		delete(f.objects, key)
		w.WriteHeader(http.StatusNoContent)
	case !exists:
		fakeS3Error(w, http.StatusNotFound, "NoSuchKey")
	default:
		w.Header().Set("Last-Modified", object.modified.UTC().Format(http.TimeFormat))
		http.ServeContent(w, r, "", object.modified, bytes.NewReader([]byte(object.body)))
	}
}

func (f *fakeS3) list(w http.ResponseWriter, query url.Values) {
	type content struct {
		Key          string
		LastModified string
		Size         int
	}
	result := struct {
		XMLName               xml.Name `xml:"ListBucketResult"`
		EncodingType          string   `xml:",omitempty"`
		IsTruncated           bool
		NextContinuationToken string `xml:",omitempty"`
		Contents              []content
	}{}

	keys := f.keysLocked()
	if f.unsorted {
		slices.Reverse(keys)
	}
	if token, _ := hex.DecodeString(query.Get("continuation-token")); len(token) > 0 {
		keys = slices.DeleteFunc(keys, func(key string) bool { return key <= string(token) })
	}
	if len(keys) > f.pageSize {
		keys = keys[:f.pageSize]
		result.IsTruncated = true
		if !f.noToken {
			result.NextContinuationToken = hex.EncodeToString([]byte(keys[len(keys)-1]))
		}
	}

	encode := query.Get("encoding-type") == "url" && !f.rawKeys
	if encode {
		result.EncodingType = "url"
	}
	for _, key := range keys {
		object := f.objects[key]
		if encode {
			key = strings.ReplaceAll(url.QueryEscape(key), "%2F", "/")
		}
		result.Contents = append(result.Contents, content{key, object.modified.UTC().Format("2006-01-02T15:04:05.000Z"), len(object.body)})
	}

	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(result)
}

func fakeS3Error(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, "<Error><Code>"+code+"</Code><Message>"+code+"</Message></Error>")
}

func (f *fakeS3) keysLocked() []string {
	keys := make([]string, 0, len(f.objects))
	for key := range f.objects {
		keys = append(keys, key)
	}
	slices.Sort(keys)

	return keys
}

func (f *fakeS3) keys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.keysLocked()
}

func (f *fakeS3) count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	n := 0
	for _, request := range f.requests {
		if strings.HasPrefix(request, method) {
			n++
		}
	}

	return n
}

func (f *fakeS3) setIntercept(intercept func(method, key string) int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.intercept = intercept
}

func (f *fakeS3) put(key, body string, age time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.objects[key] = fakeObject{body: body, modified: time.Now().Add(-age)}
}

const fakeMetadata = `{"ContentType":"text/plain","ContentLength":5,"Downloads":0,"MaxDownloads":-1,"MaxDate":"0001-01-01T00:00:00Z","DeletionToken":"abcdefabcdef","Encrypted":false,"DecryptedContentType":""}`

func (f *fakeS3) putUpload(file string, age time.Duration) {
	f.put(file, "hello", age)
	f.put(file+".metadata", fakeMetadata, age)
}
