package tenant

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTrialCredentialsStayOnAssignedEndpoints(t *testing.T) {
	previous := credentials
	t.Cleanup(func() { credentials = previous })
	const origin = "http://127.0.0.1:8428"
	credentials = func() *auth {
		return &auth{ID: "101", Token: "test", Origins: []string{origin}, GRPC: "127.0.0.1:4317"}
	}
	calls := 0
	client := Client(&http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Header.Get("X-Scope-OrgID") != "101" || req.Header.Get("Authorization") != "Bearer test" {
			t.Fatal("trial request is missing its tenant context")
		}
		return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: http.Header{"Location": {"http://127.0.0.1:8429/other"}}, Body: io.NopCloser(strings.NewReader(""))}, nil
	})})
	req, err := http.NewRequest(http.MethodGet, origin+"/api/v1/query", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.Do(req); err == nil || calls != 1 || req.Header.Get("Authorization") != "" {
		t.Fatal("redirect escaped origin or changed caller headers")
	}

	called := 0
	invoke := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		called++
		md, _ := metadata.FromOutgoingContext(ctx)
		if strings.Join(md.Get("x-scope-orgid"), ",") != "101" || strings.Join(md.Get("authorization"), ",") != "Bearer test" {
			t.Fatal("trial gRPC metadata does not match the HTTP context")
		}
		return nil
	}
	for _, addr := range []string{"127.0.0.1:4317", "127.0.0.1:4318"} {
		err = Interceptor(addr)(context.Background(), "/test/Export", nil, nil, nil, invoke)
		if (err == nil) != (addr == "127.0.0.1:4317") {
			t.Fatalf("incorrect gRPC destination decision for %s", addr)
		}
	}
	if called != 1 {
		t.Fatal("unexpected gRPC delivery")
	}
}
