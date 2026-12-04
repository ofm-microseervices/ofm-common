package kafka

import (
	"testing"
	"time"

	segmentkafka "github.com/segmentio/kafka-go"
)

func TestConsumerReaderConfigUsesBoundedCommitBatch(t *testing.T) {
	cfg := ConsumerReaderConfig(segmentkafka.ReaderConfig{
		Brokers: []string{"kafka:9092"},
		Topic:   "mail.send",
		GroupID: "mail-service",
	})

	if cfg.CommitInterval <= 0 {
		t.Fatalf("expected a non-zero async commit interval, got %s", cfg.CommitInterval)
	}
	if cfg.CommitInterval > 200*time.Millisecond {
		t.Fatalf("commit interval %s exceeds 200ms", cfg.CommitInterval)
	}
}

func TestConsumerReaderConfigPreservesExplicitCommitInterval(t *testing.T) {
	want := 75 * time.Millisecond
	cfg := ConsumerReaderConfig(segmentkafka.ReaderConfig{CommitInterval: want})
	if cfg.CommitInterval != want {
		t.Fatalf("explicit commit interval changed: got %s, want %s", cfg.CommitInterval, want)
	}
}
