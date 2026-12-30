package telemetry

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

type runtimeSnapshot struct {
	at         time.Time
	goroutines float64
	heapAlloc  float64
	sysBytes   float64
	gcCycles   float64
	rssBytes   float64
}

type runtimeSampler struct {
	mu   sync.Mutex
	last runtimeSnapshot
}

func (s *runtimeSampler) sample() runtimeSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if !s.last.at.IsZero() && now.Sub(s.last.at) < 500*time.Millisecond {
		return s.last
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rss := readLinuxRSSBytes()
	if rss <= 0 {
		// Portable fallback when /proc/self/statm is unavailable (macOS / Windows).
		rss = float64(ms.HeapSys + ms.StackSys)
	}
	s.last = runtimeSnapshot{
		at:         now,
		goroutines: float64(runtime.NumGoroutine()),
		heapAlloc:  float64(ms.HeapAlloc),
		sysBytes:   float64(ms.Sys),
		gcCycles:   float64(ms.NumGC),
		rssBytes:   rss,
	}
	return s.last
}

func readLinuxRSSBytes() float64 {
	raw, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(raw))
	if len(fields) < 2 {
		return 0
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || pages <= 0 {
		return 0
	}
	return float64(pages) * float64(os.Getpagesize())
}

// RegisterRuntimeMetrics attaches zero-dependency Go runtime and process memory
// gauges to r. It is registered automatically on DefaultRegistry().
func RegisterRuntimeMetrics(r *Registry) {
	if r == nil {
		return
	}
	sampler := &runtimeSampler{}
	r.Gauge("hok_go_goroutines", "Number of live Go goroutines.").
		Func(nil, func() float64 { return sampler.sample().goroutines })
	r.Gauge("hok_go_memstats_alloc_bytes", "Bytes of live heap objects allocated by the Go runtime.").
		Func(nil, func() float64 { return sampler.sample().heapAlloc })
	r.Gauge("hok_go_memstats_sys_bytes", "Total virtual bytes of memory obtained from the OS by the Go runtime.").
		Func(nil, func() float64 { return sampler.sample().sysBytes })
	r.Gauge("hok_go_gc_cycles_total", "Completed Go garbage collection cycles.").
		Func(nil, func() float64 { return sampler.sample().gcCycles })
	r.Gauge("hok_process_resident_memory_bytes", "Resident set size (RSS) memory in bytes (exact on Linux via /proc/self/statm, heap+stack estimate elsewhere).").
		Func(nil, func() float64 { return sampler.sample().rssBytes })
}

func init() {
	RegisterRuntimeMetrics(defaultRegistry)
}
