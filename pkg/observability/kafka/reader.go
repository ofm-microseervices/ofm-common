package kafka

import (
	"time"

	segmentkafka "github.com/segmentio/kafka-go"
)

const consumerCommitInterval = 200 * time.Millisecond

// ConsumerReaderConfig applies the shared bounded commit interval to a Kafka
// consumer reader. Batching commits avoids a broker round trip after every
// message while keeping the normal offset acknowledgement window short.
func ConsumerReaderConfig(cfg segmentkafka.ReaderConfig) segmentkafka.ReaderConfig {
	if cfg.CommitInterval == 0 {
		cfg.CommitInterval = consumerCommitInterval
	}
	return cfg
}
