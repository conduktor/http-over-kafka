package gateway_test

import (
	"context"
	"fmt"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"testing"
	"time"
)

func TestReviewObserveShutdown(t *testing.T) {
	b := kafkatest.Dedicated(t)
	up, _ := echoB(t)
	name := "paused"
	g := startGateway(t, gwOpts{brokers: b.Brokers, timeout: time.Second, observeQueueSize: 4}, loadService(t, name, []byte("x-conduktor-mode: observe\n"+echoSpec), up.URL))
	g.waitReady(t)
	b.Pause(t)
	paused := true
	defer func() {
		if paused {
			b.Unpause(t)
		}
	}()
	for i := 0; i < 32; i++ {
		resp, _ := call(t, g, name, "POST", fmt.Sprintf("/echo/%d", i), "", nil)
		if resp.StatusCode != 200 {
			t.Fatal(resp.StatusCode)
		}
	}
	pre := g.ObservedDropped()
	stopped := make(chan struct{})
	go func() { g.stop(); close(stopped) }()
	select {
	case <-stopped:
		t.Log("stopped while paused")
	case <-time.After(2 * time.Second):
		t.Log("still stopping")
	}
	b.Unpause(t)
	paused = false
	<-stopped
	cl, err := kgo.NewClient(kgo.SeedBrokers(b.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, wire.ResultTopic(name))
	if err != nil {
		t.Fatal(err)
	}
	var written int64
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err != nil {
			t.Fatal(o.Err)
		}
		written += o.Offset
	})
	t.Logf("HTTP=32 preStopDropped=%d postStopDropped=%d committed=%d unaccounted=%d", pre, g.ObservedDropped(), written, 32-written-g.ObservedDropped())
	if written+g.ObservedDropped() != 32 {
		t.Error("observed drops undercounted")
	}
}
