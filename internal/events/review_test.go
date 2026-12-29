package events_test

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
)

func eventCounter() int {
	var b strings.Builder
	telemetry.DefaultRegistry().WritePrometheus(&b)
	n := 0
	for _, line := range strings.Split(b.String(), "\n") {
		if strings.HasPrefix(line, "hok_deriver_events_total{") {
			fields := strings.Fields(line)
			x, _ := strconv.Atoi(fields[len(fields)-1])
			n += x
		}
	}
	return n
}
func TestReviewMetrics(t *testing.T) {
	before := eventCounter()
	TestDeriverRebalanceAbortsHeldTransaction(t)
	after := eventCounter()
	t.Logf("read_committed=30 counter delta=%d", after-before)
	if after-before != 30 {
		t.Error("counter includes aborted attempts")
	}
}
func TestReviewScopedBridge(t *testing.T) {
	f := newFixture(t)
	keys, err := identity.ParseTrustedKeys(identity.RoleBridge, f.name+"@"+f.trusted)
	if err != nil {
		t.Fatal(err)
	}
	d, err := events.New(events.Config{Brokers: kafkatest.Brokers(t), Service: f.svc, Instance: "review", BridgeKeys: keys, SessionTimeout: shortSession, DedupWindow: testWindow})
	if err != nil {
		t.Fatal(err)
	}
	want := f.created(10)
	r := start(d)
	f.caughtUp(30 * time.Second)
	r.stop(t)
	f.checkEvents(want)
	t.Log("service-scoped bridge -> 10/10 events")
}
