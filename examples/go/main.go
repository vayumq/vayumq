// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

// Produce 3 records to `hello-go` and read them back with franz-go.
//
//	go run .            # BOOTSTRAP=host:port to use another broker
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	boot, topic := env("BOOTSTRAP", "localhost:9092"), env("TOPIC", "hello-go")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.ConsumeTopics(topic), kgo.ConsumerGroup("example-go"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		panic(err)
	}
	defer cl.Close()

	// Create the topic; an "already exists" error is fine.
	kadm.NewClient(cl).CreateTopics(ctx, 3, 1, nil, topic)

	for i := range 3 {
		r := &kgo.Record{Topic: topic, Key: fmt.Appendf(nil, "k%d", i), Value: fmt.Appendf(nil, "hello %d", i)}
		if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
			panic(err)
		}
	}
	fmt.Println("produced 3 records")

	for got := 0; got < 3; {
		fs := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			panic("timed out waiting for records")
		}
		fs.EachError(func(t string, p int32, err error) { panic(fmt.Sprintf("fetch %s/%d: %v", t, p, err)) })
		fs.EachRecord(func(r *kgo.Record) {
			fmt.Printf("consumed %s=%s (partition %d, offset %d)\n", r.Key, r.Value, r.Partition, r.Offset)
			got++
		})
	}
	// Commit before exiting, so a second run reads only new records.
	if err := cl.CommitUncommittedOffsets(ctx); err != nil {
		panic(err)
	}
}
