package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/conduktor/http-over-kafka/api"
)

func TestHokStrimziAndGatewayAPICLI(t *testing.T) {
	dir := t.TempDir()
	ordersSpec := filepath.Join(dir, "orders.openapi.yaml")
	paymentsSpec := filepath.Join(dir, "payments.openapi.yaml")
	if err := os.WriteFile(ordersSpec, api.Orders, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paymentsSpec, api.Payments, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. hok strimzi multi-service output to file (default kafka.strimzi.io/v1).
	strimziOut := filepath.Join(dir, "strimzi.yaml")
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{
		"strimzi",
		"-cluster", "amq-prod",
		"-namespace", "kafka",
		"-gateway-prefix", "hok-gateway",
		"-gateway-replicas", "2",
		"-strict-reply-acl",
		"-out", strimziOut,
		"orders=" + ordersSpec,
		"payments=" + paymentsSpec,
	}, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("hok strimzi exit=%d stderr=%s", code, stderr.String())
	}
	rawStrimzi, err := os.ReadFile(strimziOut)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"apiVersion: kafka.strimzi.io/v1",
		"kind: KafkaTopic",
		"kind: KafkaUser",
		"strimzi.io/cluster: amq-prod",
		"topicName: http.bridge-state.orders",
	} {
		if !strings.Contains(string(rawStrimzi), want) {
			t.Errorf("strimzi output missing %q", want)
		}
	}

	// 2. hok gateway-api output to stdout.
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{
		"gateway-api",
		"-parent", "istio-gateway",
		"-hostnames", "orders.example.com",
		"-direct-reads",
		"-upstream-service", "orders:8081",
		ordersSpec,
	}, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("hok gateway-api exit=%d stderr=%s", code, stderr.String())
	}
	for _, want := range []string{
		"apiVersion: gateway.networking.k8s.io/v1",
		"kind: HTTPRoute",
		"orders.example.com",
		"name: hok-http-over-kafka-gateway",
		"name: orders",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("gateway-api output missing %q:\n%s", want, stdout.String())
		}
	}
}
