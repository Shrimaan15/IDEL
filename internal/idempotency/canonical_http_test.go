package idempotency

import (
	"net/http"
	"testing"
)

func TestHashHTTPRequestCanonicalizesJSONAndRelevantHeaders(t *testing.T) {
	firstHeaders := http.Header{
		"Content-Type": []string{"Application/JSON; charset=utf-8"},
		"X-Client-Id":  []string{" client-a "},
	}
	secondHeaders := http.Header{
		"Content-Type": []string{"application/json;charset=UTF-8"},
		"X-Client-Id":  []string{"client-a"},
	}
	first, err := HashHTTPRequest(
		"post",
		"/v1//postings/",
		firstHeaders,
		[]byte(`{"amount":1.0,"nested":{"a":true,"b":[2,3]}}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	second, err := HashHTTPRequest(
		"POST",
		"/v1/postings",
		secondHeaders,
		[]byte(" { \"nested\" : {\"b\":[2e0,3.00],\"a\":true}, \"amount\":1 } "),
	)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("semantically identical requests have different hashes: %s != %s", first, second)
	}
}

func TestHashHTTPRequestIncludesMethodPathAndRelevantHeaders(t *testing.T) {
	base, err := HashHTTPRequest("POST", "/v1/postings", http.Header{
		"Content-Type": []string{"application/json"},
		"X-Client-Id":  []string{"client-a"},
	}, []byte(`{"currency":"USD"}`))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		method  string
		path    string
		headers http.Header
	}{
		{
			name:   "method",
			method: "PUT",
			path:   "/v1/postings",
			headers: http.Header{
				"Content-Type": []string{"application/json"},
				"X-Client-Id":  []string{"client-a"},
			},
		},
		{
			name:   "path",
			method: "POST",
			path:   "/v1/other",
			headers: http.Header{
				"Content-Type": []string{"application/json"},
				"X-Client-Id":  []string{"client-a"},
			},
		},
		{
			name:   "client header",
			method: "POST",
			path:   "/v1/postings",
			headers: http.Header{
				"Content-Type": []string{"application/json"},
				"X-Client-Id":  []string{"client-b"},
			},
		},
		{
			name:   "content type",
			method: "POST",
			path:   "/v1/postings",
			headers: http.Header{
				"Content-Type": []string{"application/problem+json"},
				"X-Client-Id":  []string{"client-a"},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := HashHTTPRequest(test.method, test.path, test.headers, []byte(`{"currency":"USD"}`))
			if err != nil {
				t.Fatal(err)
			}
			if got == base {
				t.Fatal("request fingerprint did not include changed metadata")
			}
		})
	}
}

func TestCanonicalizeJSONRejectsMultipleValues(t *testing.T) {
	if _, err := CanonicalizeJSON([]byte(`{} {}`)); err == nil {
		t.Fatal("expected multiple JSON values to be rejected")
	}
}
