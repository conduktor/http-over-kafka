package gateway_test

import (
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/gateway"
)

func TestReviewNoOperationID(t *testing.T) {
	spec := strings.Replace(reviewSpec, "operationId: read, ", "", 1)
	spec = strings.Replace(spec, "head: {operationId: isThere, ", "head: {security: [], operationId: isThere, ", 1)
	spec = strings.Replace(spec, "operationId: obs, ", "operationId: obs, security: [], ", 1)
	up, rec := echoB(t)
	svc := loadService(t, "noid", []byte(spec), up.URL)
	_, err := gateway.New(gateway.Config{
		Instance: "noid", Services: []gateway.Service{svc}, Signer: keys().gateway, BridgeKeys: keys().bridgeTrust, Brokers: []string{"127.0.0.1:1"}, Auth: &gateway.Authenticator{Mode: gateway.AuthModeAnonymous}, Partitions: 3, Timeout: time.Second, CommandTTL: time.Minute,
	})
	if err != nil {
		if !strings.Contains(err.Error(), "requires") {
			t.Fatal(err)
		}
		return
	}
	g := startGateway(t, gwOpts{brokers: []string{"127.0.0.1:1"}}, svc)
	resp, _ := call(t, g, "noid", "GET", "/echo/1", "", nil)
	t.Logf("secured GET without operationId, no provider credentials, gateway started, upstream returned %d, token header present=%v uri=%s", resp.StatusCode, rec.all()[0].Header.Get("X-Token") != "", rec.all()[0].RequestURI)
	t.Error("expected startup to reject missing required provider credentials")
}
