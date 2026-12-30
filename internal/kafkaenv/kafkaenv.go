// Package kafkaenv holds the Kafka settings every binary must agree on.
// Topics are provisioned explicitly: the compose broker has auto-creation
// off, so a forgotten topic fails loudly instead of appearing with defaults.
package kafkaenv

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const BrokersEnv = "KAFKA_BROKERS"

// MaxMessageBytes fits a Result (command + response, each up to
// wire.MaxBodyBytes, base64 in the worst case) with headroom. Topics and
// producers both need it; Kafka's 1 MiB default would reject large results.
const MaxMessageBytes = 8 << 20

func BrokersFromEnv() ([]string, error) {
	v := os.Getenv(BrokersEnv)
	if v == "" {
		return nil, fmt.Errorf("%s is not set (e.g. localhost:9092)", BrokersEnv)
	}
	if err := ValidateEnv(); err != nil {
		return nil, err
	}
	var brokers []string
	for b := range strings.SplitSeq(v, ",") {
		if b = strings.TrimSpace(b); b != "" {
			brokers = append(brokers, b)
		}
	}
	if len(brokers) == 0 {
		return nil, fmt.Errorf("%s is not set (e.g. localhost:9092)", BrokersEnv)
	}
	return brokers, nil
}

// ClientOptsFromEnv returns the base options for every client, including any
// TLS and SASL options configured via HOK_KAFKA_* environment variables.
// Producers are idempotent with acks=all (franz-go defaults, restated so
// nobody weakens them by accident); extra options are appended and may override.
func ClientOptsFromEnv(brokers []string, extra ...kgo.Opt) ([]kgo.Opt, error) {
	sec, err := SecurityOptsFromEnv()
	if err != nil {
		return nil, err
	}
	opts := make([]kgo.Opt, 0, 3+len(sec)+len(extra))
	opts = append(opts,
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchMaxBytes(MaxMessageBytes),
	)
	opts = append(opts, sec...)
	return append(opts, extra...), nil
}

// ClientOpts are the base options for every client, automatically applying
// TLS and SASL settings from HOK_KAFKA_* environment variables. Call
// BrokersFromEnv or ValidateEnv at startup to surface configuration errors
// cleanly; ClientOpts panics rather than silently dropping security settings
// if invalid HOK_KAFKA_* variables are present.
func ClientOpts(brokers []string, extra ...kgo.Opt) []kgo.Opt {
	opts, err := ClientOptsFromEnv(brokers, extra...)
	if err != nil {
		panic(fmt.Sprintf("kafkaenv: %v", err))
	}
	return opts
}

type Topic struct {
	Name       string
	Partitions int32
	Configs    map[string]*string
	// ReplicationFactor 0 means the broker default.
	ReplicationFactor int16
}

func ptr(s string) *string { return &s }

func baseConfigs() map[string]*string {
	return map[string]*string{"max.message.bytes": ptr(strconv.Itoa(MaxMessageBytes))}
}

// ServiceTopics are the command and result topics of a service, with the same
// partition count so a result shares its command's partition number.
func ServiceTopics(service string, partitions int32) []Topic {
	return []Topic{CommandTopic(service, partitions), ResultTopic(service, partitions)}
}

// CommandTopic is created by its producer, the gateway.
func CommandTopic(service string, partitions int32) Topic {
	return Topic{Name: wire.CommandTopic(service), Partitions: partitions, Configs: baseConfigs()}
}

// ResultTopic is created by its producer, the bridge, with the command
// topic's actual partition count.
func ResultTopic(service string, partitions int32) Topic {
	return Topic{Name: wire.ResultTopic(service), Partitions: partitions, Configs: baseConfigs()}
}

// DLQTopic is created by the bridge for dead-lettered async commands.
func DLQTopic(service string, partitions int32) Topic {
	return Topic{Name: wire.DLQTopic(service), Partitions: partitions, Configs: baseConfigs()}
}

// ReplyTopic is a gateway instance's private reply topic. One partition: one
// reader. Replies are only useful while a caller waits, hence short retention.
func ReplyTopic(gatewayInstance string) Topic {
	c := baseConfigs()
	c["retention.ms"] = ptr("3600000")
	return Topic{Name: wire.ReplyTopic(gatewayInstance), Partitions: 1, Configs: c}
}

// EventTopic is a domain event topic declared by an x-conduktor-event mapping.
func EventTopic(name string, partitions int32) Topic {
	return Topic{Name: name, Partitions: partitions, Configs: baseConfigs()}
}

// EnsureTopics creates missing topics and leaves existing ones untouched. It
// checks ListTopics first so least-privilege Kafka principals on pre-provisioned
// GitOps clusters (e.g. Strimzi / Red Hat AMQ Streams / Conduktor without
// CreateTopics ACLs) do not fail with TopicAuthorizationFailed on boot.
func EnsureTopics(ctx context.Context, adm *kadm.Client, topics ...Topic) error {
	if len(topics) == 0 {
		return nil
	}
	names := make([]string, 0, len(topics))
	for _, t := range topics {
		names = append(names, t.Name)
	}
	existing, err := adm.ListTopics(ctx, names...)
	if err != nil {
		return fmt.Errorf("describe topics: %w", err)
	}

	var errs []error
	for _, t := range topics {
		if d, ok := existing[t.Name]; ok {
			if d.Err == nil {
				continue
			}
			if !errors.Is(d.Err, kerr.UnknownTopicOrPartition) {
				errs = append(errs, fmt.Errorf("describe topic %s: %w", t.Name, d.Err))
				continue
			}
		}
		// kadm.CreateTopic returns the per-topic error as err too.
		_, err := adm.CreateTopic(ctx, t.Partitions, cmp.Or(t.ReplicationFactor, -1), t.Configs, t.Name)
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			errs = append(errs, fmt.Errorf("create topic %s: %w", t.Name, err))
		}
	}
	return errors.Join(errs...)
}

// TopicMaxMessageBytes queries effective max.message.bytes for topics on a
// best-effort basis. Topics that cannot be described (for example when
// least-privilege ACLs omit DescribeConfigs) are omitted from the returned map.
func TopicMaxMessageBytes(ctx context.Context, adm *kadm.Client, topics ...string) map[string]int {
	if adm == nil || len(topics) == 0 {
		return nil
	}
	rcs, err := adm.DescribeTopicConfigs(ctx, topics...)
	if err != nil {
		return nil
	}
	out := make(map[string]int, len(topics))
	for _, t := range topics {
		rc, err := rcs.On(t, nil)
		if err != nil || rc.Err != nil {
			continue
		}
		for _, c := range rc.Configs {
			if c.Key == "max.message.bytes" && c.Value != nil {
				if n, perr := strconv.Atoi(*c.Value); perr == nil && n > 0 {
					out[t] = n
				}
			}
		}
	}
	return out
}
