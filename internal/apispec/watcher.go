package apispec

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

// SpecWatchIntervalEnv configures the polling interval for OpenAPI file
// hot-reloading (default "2s"; "0" or "off" disables periodic polling while
// still honoring SIGHUP when configured).
const SpecWatchIntervalEnv = "HOK_SPEC_WATCH_INTERVAL"

// DefaultSpecWatchInterval is the default interval for checking mounted
// OpenAPI contract files (e.g. Kubernetes ConfigMap symlink updates).
const DefaultSpecWatchInterval = 2 * time.Second

var specReloadsTotal = telemetry.RegisterCounter(
	"hok_spec_reloads_total",
	"OpenAPI contract hot-reload attempts partitioned by service and result (ok or error).",
)

// WatchIntervalFromEnv parses HOK_SPEC_WATCH_INTERVAL, returning
// DefaultSpecWatchInterval when unset and 0 when disabled ("0", "off", "false").
func WatchIntervalFromEnv() (time.Duration, error) {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(SpecWatchIntervalEnv)))
	switch raw {
	case "":
		return DefaultSpecWatchInterval, nil
	case "0", "off", "false", "disabled":
		return 0, nil
	default:
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return 0, fmt.Errorf("%s %q: want a non-negative duration or 'off'", SpecWatchIntervalEnv, raw)
		}
		return d, nil
	}
}

// WatchConfig configures background OpenAPI contract hot-reloading.
type WatchConfig struct {
	// Files maps each service name to its OpenAPI YAML/JSON file path.
	Files map[string]string
	// LoadOptions are passed to LoadWithOptions when parsing updated files.
	LoadOptions LoadOptions
	// Interval is how often files are checked for content changes (0 disables
	// timer polling and relies solely on SignalCh).
	Interval time.Duration
	// SignalCh optionally triggers an immediate check (e.g. on syscall.SIGHUP).
	SignalCh <-chan os.Signal
	// Logger receives structured reload events; nil defaults to slog.Default().
	Logger *slog.Logger
	// Apply atomically installs the newly validated contract into the live
	// component. Returning an error keeps the previous contract active.
	Apply func(service string, spec *Service, raw []byte) error
}

// WatchFiles monitors OpenAPI contract files (including Kubernetes ConfigMap
// atomic ..data symlink swaps) until ctx is cancelled. Invalid edits or failed
// Apply callbacks are logged and counted without disturbing active traffic.
func WatchFiles(ctx context.Context, cfg WatchConfig) {
	if len(cfg.Files) == 0 || cfg.Apply == nil || (cfg.Interval <= 0 && cfg.SignalCh == nil) {
		return
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	services := make([]string, 0, len(cfg.Files))
	cleanPaths := make(map[string]string, len(cfg.Files))
	lastDigest := make(map[string][32]byte, len(cfg.Files))
	haveDigest := make(map[string]bool, len(cfg.Files))

	for svc, p := range cfg.Files {
		if wire.ValidateName("service", svc) != nil || p == "" {
			continue
		}
		cp := filepath.Clean(p)
		services = append(services, svc)
		cleanPaths[svc] = cp
		if raw, err := os.ReadFile(cp); err == nil {
			lastDigest[svc] = sha256.Sum256(raw)
			haveDigest[svc] = true
		}
	}
	slices.Sort(services)
	if len(services) == 0 {
		return
	}

	checkAll := func(trigger string) {
		for _, svc := range services {
			p := cleanPaths[svc]
			raw, err := os.ReadFile(p)
			if err != nil {
				// During a non-atomic local editor save, a transient missing file
				// is logged at warn and retried on the next tick.
				log.Warn("openapi spec reload read failed; keeping active contract",
					"service", svc, "path", p, "trigger", trigger, "err", err)
				continue
			}
			sum := sha256.Sum256(raw)
			if haveDigest[svc] && lastDigest[svc] == sum {
				continue
			}
			parsed, err := LoadWithOptions(svc, raw, cfg.LoadOptions)
			if err != nil {
				// Record the failed digest so a broken ConfigMap logs once per
				// change instead of spamming errors every 2s until fixed.
				lastDigest[svc] = sum
				haveDigest[svc] = true
				specReloadsTotal.Inc(telemetry.Labels{"service": svc, "result": "error"})
				log.Error("openapi spec reload rejected; keeping active contract",
					"service", svc, "path", p, "trigger", trigger, "err", err)
				continue
			}
			if err := cfg.Apply(svc, parsed, raw); err != nil {
				lastDigest[svc] = sum
				haveDigest[svc] = true
				specReloadsTotal.Inc(telemetry.Labels{"service": svc, "result": "error"})
				log.Error("openapi spec apply failed; keeping active contract",
					"service", svc, "path", p, "trigger", trigger, "err", err)
				continue
			}
			lastDigest[svc] = sum
			haveDigest[svc] = true
			specReloadsTotal.Inc(telemetry.Labels{"service": svc, "result": "ok"})
			log.Info("openapi spec hot-reloaded",
				"service", svc, "path", p, "trigger", trigger, "operations", len(parsed.Operations()))
		}
	}

	var tickerC <-chan time.Time
	if cfg.Interval > 0 {
		t := time.NewTicker(cfg.Interval)
		defer t.Stop()
		tickerC = t.C
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-tickerC:
			checkAll("poll")
		case sig, ok := <-cfg.SignalCh:
			if !ok {
				cfg.SignalCh = nil
				if tickerC == nil {
					return
				}
				continue
			}
			checkAll("signal:" + sig.String())
		}
	}
}
