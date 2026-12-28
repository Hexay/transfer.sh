package storage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"
)

func TestS3PurgeRefusedDelete(t *testing.T) {
	for _, refused := range []string{"b/file", "b/file.metadata"} {
		t.Run(refused, func(t *testing.T) {
			fake, s := newFakeS3(t)
			for _, token := range []string{"a", "b", "c"} {
				fake.putUpload(token+"/file", expiredAge)
			}
			fake.setIntercept(func(method, key string) int {
				if method == http.MethodDelete && key == refused {
					return http.StatusForbidden
				}
				return 0
			})

			if err := s.Purge(context.Background(), purgeLimit); err == nil {
				t.Error("a refused delete was reported as success")
			}
			// the metadata has to outlive the file, or the next run doesn't recognize the upload
			if !slices.Contains(fake.keys(), "b/file.metadata") || len(fake.keys()) > 2 {
				t.Errorf("objects left in the bucket: %q", fake.keys())
			}

			fake.setIntercept(nil)
			if err := s.Purge(context.Background(), purgeLimit); err != nil {
				t.Fatal(err)
			}
			checkKeys(t, fake)
		})
	}
}

func TestS3PurgeListingErrors(t *testing.T) {
	testCases := []struct {
		name    string
		breakIt func(fake *fakeS3)
	}{
		{"refused second page", func(fake *fakeS3) {
			lists := 0
			fake.intercept = func(_, key string) int {
				if key == "" {
					lists++
				}
				if key == "" && lists == 2 {
					return http.StatusForbidden
				}
				return 0
			}
		}},
		{"no continuation token", func(fake *fakeS3) { fake.noToken = true }},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			fake, s := newFakeS3(t)
			fake.pageSize = 2
			fake.putUpload("a/file", expiredAge)
			fake.putUpload("b/file", expiredAge)
			testCase.breakIt(fake)

			if err := s.Purge(context.Background(), purgeLimit); err == nil {
				t.Error("an incomplete listing was reported as success")
			}
			checkKeys(t, fake, "b/file", "b/file.metadata")
		})
	}
}

func TestS3PurgeUnsortedListing(t *testing.T) {
	fake, s := newFakeS3(t)
	fake.unsorted = true
	fake.putUpload("new/file", recentAge)
	fake.put("new/file.metadata", fakeMetadata, expiredAge)
	fake.putUpload("old/file", expiredAge)
	want := fake.keys()

	if err := s.Purge(context.Background(), purgeLimit); err == nil {
		t.Error("missed uploads were reported as success")
	}
	checkKeys(t, fake, want...)
}

func TestS3PurgeCanceled(t *testing.T) {
	fake, s := newFakeS3(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := range 5 {
		fake.putUpload(fmt.Sprintf("t%d/file", i), expiredAge)
	}
	fake.setIntercept(func(method, key string) int {
		if method == http.MethodDelete && key == "t1/file.metadata" {
			cancel()
		}
		return 0
	})

	if err := s.Purge(ctx, purgeLimit); !errors.Is(err, context.Canceled) {
		t.Errorf("got error %v, want %v", err, context.Canceled)
	}
	if n := fake.count(http.MethodDelete); n != 4 {
		t.Errorf("got %d delete requests, want 4", n)
	}

	fake.setIntercept(nil)
	if err := s.Purge(context.Background(), purgeLimit); err != nil {
		t.Fatal(err)
	}
	checkKeys(t, fake)
}

func TestS3DeleteKeepsMetadataIfFileIsRefused(t *testing.T) {
	fake, s := newFakeS3(t)
	fake.putUpload("token/file", 0)
	fake.setIntercept(func(method, key string) int {
		if method == http.MethodDelete && key == "token/file" {
			return http.StatusForbidden
		}
		return 0
	})

	if err := s.Delete(context.Background(), "token", "file"); err == nil {
		t.Error("a refused delete was reported as success")
	}
	checkKeys(t, fake, "token/file", "token/file.metadata")

	fake.setIntercept(nil)
	if err := s.Delete(context.Background(), "token", "file"); err != nil {
		t.Fatal(err)
	}
	checkKeys(t, fake)
}
