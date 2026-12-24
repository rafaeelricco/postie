package httpdelivery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/rafaeelricco/postie/internal/delivery"
	"github.com/rafaeelricco/postie/internal/protocol"
	"github.com/rafaeelricco/postie/internal/stream"
)

// Destination is one HTTP endpoint Postie delivers records to, with the
// basic-auth credentials sent on every request.
type Destination struct {
	ID       string
	Endpoint string
	Username string
	Password string
}

// Client sends records to one Destination over HTTP.
type Client struct {
	HTTP        *http.Client
	Destination Destination
}

// NewClient builds a Client for destination. If client is nil, a default
// *http.Client with a 60-second timeout is used.
func NewClient(client *http.Client, destination Destination) *Client {
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	return &Client{HTTP: client, Destination: destination}
}

// Send POSTs body to the destination for record. Redirects are not followed:
// the first redirect response is returned as-is. The response body is capped
// at 64 KiB; a body over that limit is an error. The status code and body are
// then classified into a delivery.Outcome.
func (c *Client) Send(ctx context.Context, record stream.Record, body []byte) (delivery.Outcome, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Destination.Endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	setHeaders(req, c.Destination, record)
	limitReplays(req)
	req.Close = rand.IntN(rotateOneIn) == 0
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}
	client := *httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, (64<<10)+1))
	if err != nil {
		return 0, err
	}
	if len(raw) > 64<<10 {
		return 0, fmt.Errorf("destination response exceeds 64 KiB")
	}
	return classify(response.StatusCode, raw)
}

func classify(statusCode int, body []byte) (delivery.Outcome, error) {
	if statusCode < 200 || statusCode > 299 {
		return 0, fmt.Errorf("destination returned HTTP %d", statusCode)
	}
	ack, err := protocol.DecodeAcknowledgement(body)
	if err != nil {
		return 0, err
	}
	switch ack {
	case protocol.Success:
		return delivery.Delivered, nil
	case protocol.KeepGoing:
		return delivery.Skipped, nil
	default:
		return 0, fmt.Errorf("destination requested retry")
	}
}

// Gate reports whether a source's lease still permits an HTTP attempt to
// start, and the deadline that lease is good until.
type Gate interface {
	Allowed(string) bool
	LeaseDeadline() time.Time
}

// sharedTransport lets every partition reuse its connection.
// http.DefaultTransport keeps only two idle connections per host, so with more
// partitions than that it reconnects constantly and can exhaust local ports.
//
// It is shared because consumers are rebuilt on every pause and resume, and a
// transport per consumer would strand the previous one's idle connections.
var sharedTransport = newTransport()

// A receiver may serve only a few connections at once. Partitions that kept
// theirs would lock the others out until their requests time out, so a quiet
// partition gives its connection up after idleTimeout, and a busy one after
// one delivery in rotateOneIn on average.
const (
	idleTimeout = 250 * time.Millisecond
	rotateOneIn = 20
)

func newTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 0 // no limit
	transport.MaxIdleConnsPerHost = math.MaxInt
	transport.IdleConnTimeout = idleTimeout
	return transport
}

// maxReplays bounds how often net/http may resend one attempt by itself.
const maxReplays = 2

// limitReplays stops one attempt from repeating a record on every idle
// connection. The Idempotency-Key header makes net/http resend whenever a
// reused connection drops without a response, which skips the retry backoff.
func limitReplays(req *http.Request) {
	body, replays := req.GetBody, 0
	req.GetBody = func() (io.ReadCloser, error) {
		if replays == maxReplays {
			return nil, fmt.Errorf("destination dropped the connection %d times without a response", replays+1)
		}
		replays++
		return body()
	}
}

// LeaseTransport fences each HTTP attempt against the current source lease.
// It bounds an in-flight response by the lease observed when the attempt
// starts and cancels that context when the body is closed. A nil Base uses
// the transport shared by all deliveries.
type LeaseTransport struct {
	Gate   Gate
	Source string
	Base   http.RoundTripper
}

// RoundTrip refuses to start a request once Gate no longer allows Source, and
// otherwise bounds the request's context by the lease deadline observed at
// the start of the attempt, canceling that context when the response body is
// closed.
func (t LeaseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.Gate != nil && !t.Gate.Allowed(t.Source) {
		return nil, context.Canceled
	}
	base := t.Base
	if base == nil {
		base = sharedTransport
	}
	ctx := req.Context()
	var cancel context.CancelFunc
	if t.Gate != nil {
		ctx, cancel = context.WithDeadline(ctx, t.Gate.LeaseDeadline())
	}
	response, err := base.RoundTrip(req.Clone(ctx))
	if err != nil {
		if cancel != nil {
			cancel()
		}
		return nil, err
	}
	if cancel != nil {
		response.Body = &leaseBody{ReadCloser: response.Body, cancel: cancel}
	}
	return response, nil
}

type leaseBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *leaseBody) Close() error { defer b.cancel(); return b.ReadCloser.Close() }

func setHeaders(req *http.Request, destination Destination, record stream.Record) {
	req.SetBasicAuth(destination.Username, destination.Password)
	req.Header.Set("Content-Type", "application/json")
	id := stableID(record)
	req.Header.Set("X-Postie-Event-ID", id)
	req.Header.Set("X-Postie-Delivery-Generation", record.Generation.String())
	req.Header.Set("X-Postie-Replay", fmt.Sprint(record.Replay))
	req.Header.Set("X-Postie-Topic", record.Topic)
	req.Header.Set("X-Postie-Partition", fmt.Sprint(record.Partition))
	req.Header.Set("X-Postie-Offset", fmt.Sprint(record.Offset))
	req.Header.Set("Idempotency-Key", id+":"+destination.ID+":"+record.Generation.String())
}

func stableID(record stream.Record) string {
	if record.EventID != "" {
		return record.EventID
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%d", record.Topic, record.Partition, record.Offset)))
	return hex.EncodeToString(sum[:])
}
