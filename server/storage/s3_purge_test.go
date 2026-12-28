package storage

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	purgeLimit = 14 * 24 * time.Hour
	expiredAge = purgeLimit + time.Hour
	recentAge  = purgeLimit - time.Hour
)

func checkKeys(t *testing.T, fake *fakeS3, want ...string) {
	t.Helper()

	slices.Sort(want)
	if got := fake.keys(); !slices.Equal(got, want) {
		t.Errorf("objects left in the bucket:\n got %q\nwant %q", got, want)
	}
}

func TestS3PurgeDeletesExpiredUploads(t *testing.T) {
	fake, s := newFakeS3(t)
	fake.putUpload("old/file.txt", expiredAge)
	fake.putUpload("new/file.txt", recentAge)

	if err := s.Purge(context.Background(), purgeLimit); err != nil {
		t.Fatal(err)
	}
	checkKeys(t, fake, "new/file.txt", "new/file.txt.metadata")
}

func TestS3PurgeDeletesOddNames(t *testing.T) {
	names := []string{
		"a b+c%20&<d>.txt", "ünï 😀.txt", "not\ufffexml", "_", "..", ".metadata", "notes.metadata",
		// all of these are listed between "f" and "f.metadata"
		"f", "f ", "f-1", "f-2", "f.", "f.a", "f.metadat",
	}

	for _, pageSize := range []int{1, 3, 1000} {
		fake, s := newFakeS3(t)
		fake.pageSize = pageSize
		for _, name := range names {
			fake.putUpload("token/"+name, expiredAge)
		}

		if err := s.Purge(context.Background(), purgeLimit); err != nil {
			t.Fatal(err)
		}
		checkKeys(t, fake)
	}
}

func TestS3PurgeKeepsForeignObjects(t *testing.T) {
	fake, s := newFakeS3(t)
	foreign := map[string]string{
		"toplevel":                  "x",
		"toplevel.metadata":         fakeMetadata,
		"folder/":                   "",
		"token/alone.txt":           "x",
		"token/nested/a":            "x",
		"token/nested/a.metadata":   fakeMetadata,
		"my-app/a":                  "x",
		"my-app/a.metadata":         fakeMetadata,
		"/a":                        "x",
		"/a.metadata":               fakeMetadata,
		"images/a":                  "x",
		"images/a.metadata":         `{"ContentType":"image/png"}`,
		"images/b":                  "x",
		"images/b.metadata":         "not json",
		"images/c":                  "x",
		"images/c.metadata":         "null",
		"images/d":                  "x",
		"images/d.metadata":         fakeMetadata + strings.Repeat(" ", 64*1024),
		"images/lonely.metadata":    `{"title":"x"}`,
		"images/upper.txt.METADATA": fakeMetadata,
	}
	for key, body := range foreign {
		fake.put(key, body, expiredAge)
	}
	want := fake.keys()

	if err := s.Purge(context.Background(), purgeLimit); err != nil {
		t.Fatal(err)
	}
	checkKeys(t, fake, want...)
	if n := fake.count(http.MethodDelete); n != 0 {
		t.Errorf("got %d delete requests, want none", n)
	}
}

func TestS3PurgeUsesAgeOfFile(t *testing.T) {
	fake, s := newFakeS3(t)
	fake.putUpload("counted/file", expiredAge)
	fake.put("counted/file.metadata", fakeMetadata, 0)
	fake.putUpload("slow/file", recentAge)
	fake.put("slow/file.metadata", fakeMetadata, expiredAge)

	if err := s.Purge(context.Background(), purgeLimit); err != nil {
		t.Fatal(err)
	}
	checkKeys(t, fake, "slow/file", "slow/file.metadata")
}

func TestS3PurgeDeletesLeftoverMetadata(t *testing.T) {
	fake, s := newFakeS3(t)
	fake.put("failed/file.metadata", fakeMetadata, expiredAge)
	fake.put("uploading/file.metadata", fakeMetadata, 0)

	if err := s.Purge(context.Background(), purgeLimit); err != nil {
		t.Fatal(err)
	}
	checkKeys(t, fake, "uploading/file.metadata")
}

func TestS3PurgeKeepsUploadFinishedAfterListing(t *testing.T) {
	fake, s := newFakeS3(t)
	fake.put("token/file.metadata", fakeMetadata, expiredAge)
	fake.setIntercept(func(method, key string) int {
		if method == http.MethodGet && key == "token/file.metadata" {
			fake.put("token/file", "hello", 0)
		}
		return 0
	})

	if err := s.Purge(context.Background(), purgeLimit); err != nil {
		t.Fatal(err)
	}
	checkKeys(t, fake, "token/file", "token/file.metadata")
}

func TestS3PurgeReadsAllPages(t *testing.T) {
	fake, s := newFakeS3(t)
	var want []string
	for i := range 1250 {
		fake.putUpload(fmt.Sprintf("old%d/file", i), expiredAge)
	}
	for i := range 10 {
		file := fmt.Sprintf("zz%d/file", i)
		fake.putUpload(file, recentAge)
		want = append(want, file, file+".metadata")
	}

	if err := s.Purge(context.Background(), purgeLimit); err != nil {
		t.Fatal(err)
	}
	checkKeys(t, fake, want...)
	if n := fake.count("GET") - fake.count("GET old"); n != 3 {
		t.Errorf("got %d list requests, want 3", n)
	}
}

func TestS3PurgeOtherServers(t *testing.T) {
	fake, s := newFakeS3(t)
	fake.rawKeys = true
	fake.strictDelete = true
	fake.putUpload("token/100% a+b.txt", expiredAge)
	fake.putUpload("other/file", expiredAge)
	fake.setIntercept(func(method, key string) int {
		if method == http.MethodGet && key == "other/file.metadata" {
			fake.mu.Lock()
			defer fake.mu.Unlock()
			delete(fake.objects, "other/file")
		}
		return 0
	})

	if err := s.Purge(context.Background(), purgeLimit); err != nil {
		t.Fatal(err)
	}
	checkKeys(t, fake)
}
