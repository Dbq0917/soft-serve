package lfs

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestLFSHTTPClientRegressionContinuesAfterObjectError(t *testing.T) {
	pointers := []Pointer{
		{Oid: strings.Repeat("1", 64), Size: 1},
		{Oid: strings.Repeat("2", 64), Size: 1},
		{Oid: strings.Repeat("3", 64), Size: 1},
	}

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/objects/batch":
			_ = json.NewEncoder(w).Encode(BatchResponse{
				Objects: []*ObjectResponse{
					{
						Pointer: pointers[0],
						Error:   &ObjectError{Code: http.StatusNotFound, Message: "object missing"},
					},
					{
						Pointer: pointers[1],
						Actions: map[string]*Link{ActionDownload: {Href: server.URL + "/good"}},
					},
					{
						Pointer: pointers[2],
						Actions: map[string]*Link{ActionDownload: {Href: server.URL + "/bad"}},
					},
				},
			})
		case "/good":
			_, _ = io.WriteString(w, "x")
		case "/bad":
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(ErrorResponse{Message: "object unavailable"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	endpoint, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	client := &httpClient{
		client:   server.Client(),
		endpoint: endpoint,
		transfers: map[string]TransferAdapter{
			TransferBasic: &BasicTransferAdapter{server.Client()},
		},
	}

	var called []string
	err = client.Download(context.Background(), pointers, func(p Pointer, content io.ReadCloser, objectError error) error {
		called = append(called, p.Oid)
		if content != nil {
			defer content.Close() //nolint: errcheck
		}
		if objectError != nil {
			return objectError
		}
		_, _ = io.Copy(io.Discard, content)
		return nil
	})
	if err == nil {
		t.Fatal("Download() returned nil, want object errors")
	}
	if len(called) != len(pointers) {
		t.Fatalf("Download() callback called %d times, want %d", len(called), len(pointers))
	}
	for i, oid := range called {
		if oid != pointers[i].Oid {
			t.Fatalf("callback %d got object %s, want %s", i, oid, pointers[i].Oid)
		}
	}
}
