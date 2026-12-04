// Command producer reads reviews from a JSONL file and publishes them to Kafka,
// keyed by tenant, with an idempotent producer.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", envOr("KAFKA_BROKERS", "localhost:19092"), "comma-separated brokers")
	topic := flag.String("topic", envOr("KAFKA_TOPIC", "reviews.raw"), "topic to publish to")
	file := flag.String("file", "data/reviews.jsonl", "JSONL file with reviews")
	repeat := flag.Int("repeat", 1, "publish the file N times (load testing)")
	flag.Parse()

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.ProducerLinger(20*time.Millisecond),
		kgo.RequiredAcks(kgo.AllISRAcks()), // idempotent producer needs acks=all
	)
	if err != nil {
		log.Fatalf("kafka client: %v", err)
	}
	defer client.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	events, err := readEvents(*file)
	if err != nil {
		log.Fatalf("read %s: %v", *file, err)
	}

	var sent, failed, skipped atomic.Int64
	for i := 0; i < *repeat; i++ {
		for _, e := range events {
			if err := e.Validate(); err != nil {
				skipped.Add(1)
				log.Printf("skip invalid event: %v", err)
				continue
			}
			e = e.WithID()
			value, _ := e.Value()
			client.Produce(ctx, &kgo.Record{Key: e.Key(), Value: value}, func(_ *kgo.Record, err error) {
				if err != nil {
					failed.Add(1)
					log.Printf("produce failed: %v", err)
					return
				}
				sent.Add(1)
			})
		}
	}
	if err := client.Flush(ctx); err != nil {
		log.Fatalf("flush: %v", err)
	}
	log.Printf("sent=%d failed=%d skipped=%d", sent.Load(), failed.Load(), skipped.Load())
}

func readEvents(path string) ([]Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Event
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var e Event
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, sc.Err()
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
