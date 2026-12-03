// Package mq holds Kafka topic names and connection helpers.
package mq

import (
	"context"
	"crypto/tls"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"

	"github.com/Yanyi-He/shortloop/internal/platform/config"
)

// Topics. Every topic name carries a schema version; a breaking change gets a new topic.
const (
	TopicJobs        = "sl.video.jobs.v1"       // key: video_id
	TopicLifecycle   = "sl.video.lifecycle.v1"  // key: video_id
	TopicDeadLetter  = "sl.video.deadletter.v1" // key: source topic
	TopicInteraction = "sl.interaction.v1"      // key: video_id or creator_id
	TopicEvents      = "sl.client.events.v1"    // key: viewer key (user or device)
	TopicImpressions = "sl.feed.impressions.v1" // key: viewer key, co-partitioned with events
)

var AllTopics = []string{TopicJobs, TopicLifecycle, TopicDeadLetter, TopicInteraction, TopicEvents, TopicImpressions}

func Brokers() []string { return config.List("KAFKA_BROKERS", "127.0.0.1:19092") }

func security() (*tls.Config, *plain.Mechanism) {
	protocol := config.String("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
	var t *tls.Config
	var m *plain.Mechanism
	if protocol == "SSL" || protocol == "SASL_SSL" {
		t = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if strings.HasPrefix(protocol, "SASL") {
		m = &plain.Mechanism{Username: config.Required("KAFKA_USERNAME"), Password: config.Required("KAFKA_PASSWORD")}
	}
	return t, m
}

// Writer returns an idempotent-by-design producer: acks=all, hash partitioning by key so
// all events of one key land on one partition in order.
func Writer(async bool) *kafka.Writer {
	t, m := security()
	transport := &kafka.Transport{DialTimeout: 5 * time.Second, TLS: t}
	if m != nil {
		transport.SASL = *m
	}
	return &kafka.Writer{
		Addr:                   kafka.TCP(Brokers()...),
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		Transport:              transport,
		BatchTimeout:           10 * time.Millisecond,
		BatchSize:              500,
		WriteTimeout:           10 * time.Second,
		Async:                  async,
		AllowAutoTopicCreation: false,
	}
}

func Reader(group, topic string) *kafka.Reader {
	t, m := security()
	dialer := &kafka.Dialer{Timeout: 10 * time.Second, DualStack: true, TLS: t}
	if m != nil {
		dialer.SASLMechanism = *m
	}
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        Brokers(),
		GroupID:        group,
		Topic:          topic,
		Dialer:         dialer,
		MinBytes:       1,
		MaxBytes:       4 << 20,
		MaxWait:        500 * time.Millisecond,
		CommitInterval: 0, // explicit commits after processing
		StartOffset:    kafka.FirstOffset,
	})
}

// EnsureTopics creates missing topics (local and CI). Production topics are managed by infra.
func EnsureTopics(ctx context.Context, partitions int) error {
	conn, err := kafka.DialContext(ctx, "tcp", Brokers()[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	cc, err := kafka.DialContext(ctx, "tcp", controller.Host+":"+itoa(controller.Port))
	if err != nil {
		return err
	}
	defer cc.Close()
	configs := make([]kafka.TopicConfig, 0, len(AllTopics))
	for _, t := range AllTopics {
		configs = append(configs, kafka.TopicConfig{Topic: t, NumPartitions: partitions, ReplicationFactor: config.Int("KAFKA_REPLICATION", 1),
			ConfigEntries: []kafka.ConfigEntry{{ConfigName: "retention.ms", ConfigValue: "604800000"}}})
	}
	err = cc.CreateTopics(configs...)
	if err != nil && strings.Contains(err.Error(), "already exists") {
		return nil
	}
	return err
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
