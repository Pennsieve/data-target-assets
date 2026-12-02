package pennsieve

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func testCreds(accessKey string, expiresIn time.Duration) *UploadCredentials {
	return &UploadCredentials{
		AccessKeyID:     accessKey,
		SecretAccessKey: "secret",
		SessionToken:    "token",
		Expiration:      time.Now().Add(expiresIn).UTC().Format(time.RFC3339),
		Bucket:          "asset-bucket",
		Region:          "us-east-1",
		KeyPrefix:       "viewer-assets/O1/D1/asset-1/",
	}
}

func TestCredentialsRenewNearExpiry(t *testing.T) {
	renewals := 0
	renew := func(context.Context) (*UploadCredentials, error) {
		renewals++
		return testCreds("RENEWED", time.Hour), nil
	}
	cache := newRenewingCredentials(testCreds("INITIAL", 2*time.Minute), renew)

	// 1. The first call hands out the credentials from asset creation.
	got, err := cache.Retrieve(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got.AccessKeyID != "INITIAL" || renewals != 0 {
		t.Fatalf("got %s after %d renewals, want INITIAL after 0", got.AccessKeyID, renewals)
	}

	// 2. Those expire inside the renew window, so the next call renews.
	got, err = cache.Retrieve(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got.AccessKeyID != "RENEWED" || renewals != 1 {
		t.Fatalf("got %s after %d renewals, want RENEWED after 1", got.AccessKeyID, renewals)
	}

	// 3. Fresh credentials are reused until they near expiry.
	if _, err := cache.Retrieve(context.Background()); err != nil {
		t.Fatal(err)
	}
	if renewals != 1 {
		t.Fatalf("got %d renewals, want 1", renewals)
	}
}

func TestCredentialsRejectAnotherPrefix(t *testing.T) {
	renew := func(context.Context) (*UploadCredentials, error) {
		c := testCreds("RENEWED", time.Hour)
		c.KeyPrefix = "viewer-assets/O1/D1/asset-2/"
		return c, nil
	}
	cache := newRenewingCredentials(testCreds("INITIAL", time.Minute), renew)

	if _, err := cache.Retrieve(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Retrieve(context.Background()); err == nil {
		t.Fatal("got nil error, want a prefix mismatch")
	}
}

func TestCredentialsRenewFailureStopsUpload(t *testing.T) {
	renew := func(context.Context) (*UploadCredentials, error) {
		return nil, fmt.Errorf("HTTP 404: asset not found or not uploading")
	}
	cache := newRenewingCredentials(testCreds("INITIAL", time.Minute), renew)

	if _, err := cache.Retrieve(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Retrieve(context.Background()); err == nil {
		t.Fatal("got nil error, want the renew failure")
	}
}

// TestUploadFilesRenewsMidUpload runs the real uploader against a fake S3.
// The initial credentials are already inside the renew window, so requests
// after the first must be signed with renewed ones.
func TestUploadFilesRenewsMidUpload(t *testing.T) {
	var (
		mu      sync.Mutex
		keys    = map[string]bool{}
		signers = map[string]int{}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys[strings.TrimPrefix(r.URL.Path, "/asset-bucket/")] = true
		for _, key := range []string{"INITIAL", "RENEWED"} {
			if strings.Contains(r.Header.Get("Authorization"), "Credential="+key+"/") {
				signers[key]++
			}
		}
		mu.Unlock()
		w.Header().Set("ETag", `"etag"`)
	}))
	defer srv.Close()

	// Point the SDK at the fake S3 and keep it away from local AWS config.
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))

	root := t.TempDir()
	var files []string
	for i := range 40 {
		path := filepath.Join(root, "store.zarr", fmt.Sprintf("c%d", i))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("chunk"), 0o644); err != nil {
			t.Fatal(err)
		}
		files = append(files, path)
	}

	renewals := 0
	renew := func(context.Context) (*UploadCredentials, error) {
		renewals++
		return testCreds("RENEWED", time.Hour), nil
	}

	creds := testCreds("INITIAL", time.Minute)
	if err := UploadFiles(context.Background(), creds, renew, files, root); err != nil {
		t.Fatal(err)
	}

	if len(keys) != len(files) {
		t.Errorf("got %d objects, want %d", len(keys), len(files))
	}
	if !keys[creds.KeyPrefix+"store.zarr/c0"] {
		t.Errorf("missing %sstore.zarr/c0 in %v", creds.KeyPrefix, keys)
	}
	if renewals != 1 {
		t.Errorf("got %d renewals, want 1", renewals)
	}
	if signers["RENEWED"] == 0 {
		t.Errorf("no request was signed with renewed credentials: %v", signers)
	}
}
