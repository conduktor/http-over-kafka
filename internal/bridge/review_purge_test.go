package bridge

import (
	"fmt"
	"testing"
	"time"
)

func TestReviewPurge(t *testing.T) {
	now := time.Now()
	w := &partition{b: &Bridge{cfg: Config{Now: func() time.Time { return now }, PurgeInterval: time.Minute}}, st: store{entries: map[string]*entry{}}}
	for i := range 4 {
		for n := range 1000 {
			w.st.entries[fmt.Sprint(i, "-", n)] = &entry{Phase: done, PurgeAfter: now.Add(-time.Hour)}
		}
		for range 100 {
			for _, k := range w.expired(nil) {
				delete(w.st.entries, k)
			}
		}
		t.Logf("minute=%d expired remaining=%d", i+1, len(w.st.entries))
		if len(w.st.entries) != 0 {
			t.Errorf("minute %d: %d expired entries were not drained", i+1, len(w.st.entries))
		}
		now = now.Add(time.Minute)
	}
}
