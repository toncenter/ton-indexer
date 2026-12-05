package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
)

func TestPublicDocumentationRoutes(t *testing.T) {
	h := New(nil, nil, Options{})
	for _, tc := range []struct{ path, contentType string }{
		{"/api/webhooks/", "text/html"},
		{"/api/webhooks/openapi.yaml", "application/yaml"},
		{"/api/webhooks/swagger-ui.css", "text/css"},
		{"/api/webhooks/swagger-ui-bundle.js", "javascript"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", tc.path, nil))
			if w.Code != 200 || !strings.Contains(w.Header().Get("Content-Type"), tc.contentType) || w.Body.Len() == 0 {
				t.Fatalf("status=%d, type=%q, size=%d", w.Code, w.Header().Get("Content-Type"), w.Body.Len())
			}
			if strings.HasSuffix(tc.path, "openapi.yaml") && !bytes.Equal(w.Body.Bytes(), contract.Specification()) {
				t.Fatal("served schema differs from code generation input")
			}
			head := httptest.NewRecorder()
			h.ServeHTTP(head, httptest.NewRequest("HEAD", tc.path, nil))
			if head.Code != 200 || head.Body.Len() != 0 {
				t.Fatalf("HEAD returned %d and %d bytes", head.Code, head.Body.Len())
			}
		})
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/webhooks", nil))
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "/api/webhooks/" {
		t.Fatalf("unexpected documentation redirect: %d %q", w.Code, w.Header().Get("Location"))
	}
	// Public docs must neither bypass subscription ownership nor expose admin
	// endpoints, and unknown assets must not become an HTML catch-all.
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"GET", "/api/webhooks/v1/subscriptions", 401},
		{"GET", "/api/webhooks/missing.js", 404},
		{"GET", "/admin/v1/subscriptions", 404},
		{"POST", "/api/webhooks/openapi.yaml", 405},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.status {
			t.Fatalf("%s %s returned %d", tc.method, tc.path, w.Code)
		}
	}
	w = httptest.NewRecorder()
	NewAdmin(nil).ServeHTTP(w, httptest.NewRequest("GET", "/api/webhooks/", nil))
	if w.Code != 404 {
		t.Fatal("documentation exposed on admin listener")
	}
}
