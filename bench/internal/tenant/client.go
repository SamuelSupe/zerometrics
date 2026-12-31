// Package tenant adds short-lived credentials only to a trial's own endpoints.
// A standalone sender for a public target has no credential file.
package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"slices"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type auth struct {
	ID      string
	Token   string
	Origins []string
	GRPC    string
}

var credentials = sync.OnceValue(func() *auth {
	path := os.Getenv("ZM_BENCH_AUTH")
	if path == "" {
		return nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		panic("cannot read trial credentials")
	}
	var c auth
	if json.Unmarshal(b, &c) != nil || c.ID == "" || c.Token == "" || len(c.Origins) == 0 {
		panic("invalid trial credentials")
	}
	return &c
})

type transport struct {
	*auth
	base http.RoundTripper
}

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	if !slices.Contains(t.Origins, r.URL.Scheme+"://"+r.URL.Host) {
		return nil, errors.New("unexpected trial endpoint")
	}
	req := r.Clone(r.Context())
	req.Header.Set("X-Scope-OrgID", t.ID)
	req.Header.Set("Authorization", "Bearer "+t.Token)
	return t.base.RoundTrip(req)
}

func Client(c *http.Client) *http.Client {
	if a := credentials(); a != nil {
		base := c.Transport
		if base == nil {
			base = http.DefaultTransport
		}
		c.Transport = transport{a, base}
	}
	return c
}

func Interceptor(address string) grpc.UnaryClientInterceptor {
	a := credentials()
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if a != nil {
			if a.GRPC != address {
				return errors.New("unexpected trial gRPC endpoint")
			}
			ctx = metadata.AppendToOutgoingContext(ctx, "x-scope-orgid", a.ID, "authorization", "Bearer "+a.Token)
		}
		return invoke(ctx, method, req, reply, conn, opts...)
	}
}
