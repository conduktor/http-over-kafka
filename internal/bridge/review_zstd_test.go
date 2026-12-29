package bridge

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/wire"
)

func TestReviewZstd(t *testing.T) {
	signer, trust := testBridgeKeys(t)
	var wg sync.WaitGroup
	for i := range 16 {
		r, _ := largeJSONResponse(t, wire.NewRequestID(), 8+3*i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 48 {
				x := entry{Phase: done, RequestID: r.RequestID, PurgeAfter: time.Now().Add(time.Hour)}
				if err := x.setResponse(r); err != nil {
					t.Error(err)
					return
				}
				rec, err := stateRecord(signer, StateTopic("review"), int32(i), r.RequestID, x)
				if err != nil {
					t.Error(err)
					return
				}
				if err = verifyStateRecord(trust, rec); err != nil {
					t.Error(err)
					return
				}
				s := store{entries: map[string]*entry{}}
				if err = s.apply(rec); err != nil {
					t.Error(err)
					return
				}
				rr, err := s.entries[r.RequestID].response()
				if err != nil || !bytes.Equal(r.Body.Bytes(), rr.Body.Bytes()) {
					t.Error("bad replay", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	t.Log("16 parallel encoders, 768 signed state restores and replays")
}
