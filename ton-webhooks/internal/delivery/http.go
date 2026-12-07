package delivery

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

const AttemptTimeout = 15 * time.Second

var errProxyDenied = errors.New("egress denied")
var errProxyUnavailable = errors.New("egress proxy unavailable")

type proxyConnectedKey struct{}

type HTTP struct {
	client    *http.Client
	transport *http.Transport
}

// Every request uses this explicit proxy; environment NO_PROXY cannot bypass it.
func NewHTTP(proxyURL string) (*HTTP, error) {
	proxy, err := url.Parse(proxyURL)
	if err != nil || proxy.Hostname() == "" || (proxy.Scheme != "http" && proxy.Scheme != "https") {
		return nil, errors.New("invalid egress proxy")
	}
	dial := (&net.Dialer{Timeout: AttemptTimeout, KeepAlive: 30 * time.Second}).DialContext
	transport := &http.Transport{Proxy: http.ProxyURL(proxy), DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, errors.Join(errProxyUnavailable, err)
		}
		return conn, nil
	},
		TLSHandshakeTimeout: AttemptTimeout, ResponseHeaderTimeout: AttemptTimeout, ForceAttemptHTTP2: true, DisableCompression: true, MaxIdleConns: 16, MaxIdleConnsPerHost: 4, IdleConnTimeout: time.Minute,
		OnProxyConnectResponse: func(ctx context.Context, _ *url.URL, _ *http.Request, response *http.Response) error {
			if (response.StatusCode == 403 || response.StatusCode == 407) && response.Header.Get("X-Smokescreen-Error") != "" {
				return errProxyDenied
			}
			if response.StatusCode >= 500 && response.Header.Get("X-Smokescreen-Error") == "" {
				return errProxyUnavailable
			}
			if connected, ok := ctx.Value(proxyConnectedKey{}).(*atomic.Bool); ok {
				connected.Store(true)
			}
			return nil
		},
	}
	return &HTTP{transport: transport, client: &http.Client{Transport: transport, Timeout: AttemptTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (h *HTTP) Close() { h.transport.CloseIdleConnections() }
func Sign(id, timestamp string, body, secret []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = io.WriteString(mac, id+"."+timestamp+".")
	_, _ = mac.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func RetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	digits := true
	for _, c := range value {
		if c < '0' || c > '9' {
			digits = false
			break
		}
	}
	if digits {
		seconds, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return time.Hour
		}
		return time.Duration(min(seconds, 3600)) * time.Second
	}
	if date, err := http.ParseTime(value); err == nil {
		return min(max(date.Sub(now), 0), time.Hour)
	}
	return 0
}
func (h *HTTP) Send(ctx context.Context, a store.Attempt) (store.Result, error) {
	if a.DeliveryID == "" || len(a.SigningSecret) == 0 {
		return store.Result{}, errors.New("missing signing context")
	}
	if len(a.SigningSecret) != 32 {
		return store.Result{}, errors.New("invalid signing key")
	}
	started := time.Now()
	var connected atomic.Bool
	ctx = context.WithValue(ctx, proxyConnectedKey{}, &connected)
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, a.TargetURL, bytes.NewReader(a.Body))
	if err != nil {
		return store.Result{}, errors.New("invalid endpoint URL")
	}
	timestamp := strconv.FormatInt(started.Unix(), 10)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("User-Agent", "ton-webhooks/1")
	request.Header.Set("webhook-id", a.DeliveryID)
	request.Header.Set("webhook-timestamp", timestamp)
	request.Header.Set("webhook-signature", Sign(a.DeliveryID, timestamp, a.Body, a.SigningSecret))
	response, err := h.client.Do(request)
	result := store.Result{Duration: time.Since(started)}
	if err != nil {
		result.ErrorCode = "connection_error"
		var network net.Error
		if errors.Is(err, errProxyDenied) {
			result.ErrorCode = "blocked"
		} else if errors.Is(err, errProxyUnavailable) {
			result.ErrorCode = "proxy_unavailable"
		} else if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &network) && network.Timeout() {
			// Also before the CONNECT response: the proxy may still be resolving
			// or dialing a dead endpoint, so a timeout counts against it.
			result.ErrorCode = "timeout"
		} else if !connected.Load() || request.URL.Scheme == "http" {
			// The proxy socket broke before a tunnel existed. Without a tunnel
			// (plain http) any socket failure is between us and the proxy; its
			// upstream errors arrive as HTTP responses.
			result.ErrorCode = "proxy_unavailable"
		}
		return result, nil
	}
	defer response.Body.Close()
	if response.StatusCode < 100 || response.StatusCode > 599 {
		// HTTP/1 allows three-digit codes up to 999 and HTTP/2 any integer.
		// Such a code is a protocol failure of the endpoint: recording it as
		// a status would be rejected and the attempt never completed.
		result.ErrorCode = "connection_error"
		return result, nil
	}
	result.StatusCode = response.StatusCode
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		result.ErrorCode = "http_error"
		if (response.StatusCode < 200 || response.StatusCode >= 300) && response.Header.Get("X-Smokescreen-Error") != "" {
			result.StatusCode = 0
			result.ErrorCode = "blocked"
		}
		raw, _ := io.ReadAll(io.LimitReader(response.Body, 512))
		result.ResponseSnippet = string(raw)
		switch response.StatusCode {
		case 429, 502, 503, 504:
			result.RetryAfter = RetryAfter(response.Header.Get("Retry-After"), time.Now())
		}
	}
	// Small responses must reach EOF for HTTP/1.1 connection reuse. Bound the
	// drain so an endpoint cannot make us download an unlimited response body.
	_, _ = io.CopyN(io.Discard, response.Body, 64<<10)
	result.Duration = time.Since(started)
	return result, nil
}
