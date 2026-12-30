package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

type passthroughKey struct{}

type passthroughInfo struct {
	requestID string
	caller    wire.Caller
	op        *apispec.Operation
	path      string
	rawPath   string
}

var errPassthroughTimeout = errors.New("passthrough timeout")

// joinUpstreamPath joins an upstream base URL path with an incoming request URL
// path using the exact algorithm of bridge/upstream.go: trim only a literal
// trailing "/" on the escaped base path, concatenate the incoming escaped path,
// and derive Path by unescaping so Path and RawPath always agree.
func joinUpstreamPath(upstream, in *url.URL) (path, rawPath string, err error) {
	rawPath = strings.TrimSuffix(upstream.EscapedPath(), "/") + in.EscapedPath()
	path, err = url.PathUnescape(rawPath)
	if err != nil {
		return "", "", err
	}
	return path, rawPath, nil
}

// passthrough proxies a read straight to B (D8): nothing touches Kafka. The
// timeout bounds the whole exchange, body included.
func (g *Gateway) passthrough(w http.ResponseWriter, r *http.Request, requestID string, svc *service, op *apispec.Operation, caller wire.Caller) {
	path, rawPath, err := joinUpstreamPath(svc.Upstream, r.URL)
	if err != nil {
		writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", "invalid URL path escaping")
		return
	}
	ctx, cancel := context.WithTimeoutCause(r.Context(), g.cfg.Timeout, errPassthroughTimeout)
	defer cancel()
	info := passthroughInfo{
		requestID: requestID,
		caller:    caller,
		op:        op,
		path:      path,
		rawPath:   rawPath,
	}
	svc.proxy.ServeHTTP(w, r.WithContext(context.WithValue(ctx, passthroughKey{}, info)))
}

func infoOf(r *http.Request) passthroughInfo {
	return r.Context().Value(passthroughKey{}).(passthroughInfo)
}

// newPassthrough builds the proxy for one B. B receives the request the bridge
// would build for a mutation (no caller secrets, standard or declared by the
// contract; no hop-by-hop; caller identity and requestId set by us; the
// service's own credential when the operation requires one), so B sees one
// request shape whichever transport was used.
func (g *Gateway) newPassthrough(svc *service) http.Handler {
	upstream := svc.Upstream
	return &httputil.ReverseProxy{
		Transport: g.cfg.Transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			in := pr.In.URL
			info := infoOf(pr.In)
			st := svc.current()
			// Path kept exactly as received, escaping included: no cleaning,
			// no re-encoding, so "/orders/a%2Fb" stays one segment.
			pr.Out.URL = &url.URL{
				Scheme:   upstream.Scheme,
				Host:     upstream.Host,
				Path:     info.path,
				RawPath:  info.rawPath,
				RawQuery: st.Secrets.rawQuery(in.RawQuery),
			}
			pr.Out.Host = ""
			h := st.Secrets.requestHeaders(pr.In.Header).HTTP()
			if info.op != nil {
				alt, _ := svc.Credentials.Alternative(info.op) // satisfiable: checked in New
				pr.Out.URL.RawQuery = svc.Credentials.Inject(st.Spec, alt, h, pr.Out.URL.RawQuery)
			}
			h.Del(wire.CallerDelegatedByHeader)
			h.Del(wire.CallerAgentSessionHeader)
			h.Set(wire.CallerApplicationHeader, info.caller.Application)
			h.Set(wire.CallerInstanceHeader, info.caller.Instance)
			if info.caller.DelegatedBy != "" {
				h.Set(wire.CallerDelegatedByHeader, info.caller.DelegatedBy)
			}
			if info.caller.AgentSession != "" {
				h.Set(wire.CallerAgentSessionHeader, info.caller.AgentSession)
			}
			h.Set(wire.RequestIDHeader, info.requestID)
			if tp := pr.In.Header.Get("traceparent"); tp != "" {
				h.Set("Traceparent", tp)
			}
			pr.Out.Header = h
		},
		ModifyResponse: func(resp *http.Response) error {
			resp.Header.Set(wire.RequestIDHeader, infoOf(resp.Request).requestID)
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			requestID := infoOf(r).requestID
			switch {
			case errors.Is(context.Cause(r.Context()), errPassthroughTimeout):
				writeProblem(w, requestID, http.StatusGatewayTimeout, wire.ProblemTypeTimeout,
					"Gateway timeout", "no response from the service within "+g.cfg.Timeout.String())
			case r.Context().Err() != nil:
				// Caller left; nobody to answer.
			default:
				g.log.Warn("passthrough failed", "requestId", requestID, "err", err)
				writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemUpstreamUnavailable,
					"Service unavailable", "the service could not be reached")
			}
		},
	}
}
