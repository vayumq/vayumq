// franz-go compat client. Usage: go run . <bootstrap> <topic>
// Prints one "RESULT <scenario> PASS|FAIL <detail>" line per scenario.
package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const n = 1000

func result(s string, err error, detail string) {
	if err != nil {
		fmt.Printf("RESULT %s FAIL %s\n", s, strings.ReplaceAll(err.Error(), "\n", " "))
	} else {
		fmt.Printf("RESULT %s PASS %s\n", s, detail)
	}
}

// Limit: cancel discarded (go vet flags it); fine for a one-shot test process.
func ctx() context.Context {
	c, _ := context.WithTimeout(context.Background(), 30*time.Second)
	return c
}

func expected() []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("k-%d=v-%d", i, i)
	}
	sort.Strings(out)
	return out
}

func drain(cl *kgo.Client) ([]string, error) {
	var got []string
	c := ctx()
	for len(got) < n {
		fs := cl.PollFetches(c)
		if c.Err() != nil {
			return got, fmt.Errorf("timeout after %d/%d records", len(got), n)
		}
		var ferr error
		fs.EachError(func(t string, p int32, err error) { ferr = fmt.Errorf("fetch %s/%d: %w", t, p, err) })
		if ferr != nil {
			return got, ferr
		}
		fs.EachRecord(func(r *kgo.Record) { got = append(got, string(r.Key)+"="+string(r.Value)) })
	}
	return got, nil
}

func verify(got []string) error {
	sort.Strings(got)
	if strings.Join(got, ",") != strings.Join(expected(), ",") {
		return fmt.Errorf("content mismatch: got %d records", len(got))
	}
	return nil
}

func main() {
	seed, topic := os.Args[1], os.Args[2]
	opts := []kgo.Opt{kgo.SeedBrokers(seed)}

	admCl, err := kgo.NewClient(opts...)
	if err != nil {
		panic(err)
	}
	adm := kadm.NewClient(admCl)

	// a: connect + metadata
	brokers, err := adm.ListBrokers(ctx())
	if err == nil && len(brokers) == 0 {
		err = fmt.Errorf("no brokers in metadata")
	}
	result("a-connect", err, fmt.Sprintf("%d broker(s)", len(brokers)))

	// b: create topic with 3 partitions
	err = func() error {
		r, err := adm.CreateTopic(ctx(), 3, 1, nil, topic)
		if err == nil {
			err = r.Err
		}
		if err != nil {
			return err
		}
		p := 0
		for range 20 { // metadata can lag creation briefly, even on Apache Kafka
			td, err := adm.ListTopics(ctx(), topic)
			if err != nil {
				return err
			}
			if p = len(td[topic].Partitions); p == 3 {
				return nil
			}
			time.Sleep(500 * time.Millisecond)
		}
		return fmt.Errorf("metadata shows %d partitions", p)
	}()
	result("b-create", err, "3 partitions")

	// c: produce, client defaults (idempotent, acks=all)
	err = func() error {
		cl, err := kgo.NewClient(append(opts, kgo.DefaultProduceTopic(topic), kgo.RequiredAcks(kgo.AllISRAcks()))...)
		if err != nil {
			return err
		}
		defer cl.Close()
		rs := make([]*kgo.Record, n)
		for i := range rs {
			rs[i] = &kgo.Record{Key: []byte(fmt.Sprintf("k-%d", i)), Value: []byte(fmt.Sprintf("v-%d", i))}
		}
		return cl.ProduceSync(ctx(), rs...).FirstErr()
	}()
	result("c-produce", err, fmt.Sprintf("%d records", n))

	// d: assign all partitions from earliest
	err = func() error {
		cl, err := kgo.NewClient(append(opts, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart(), 2: kgo.NewOffset().AtStart()},
		}))...)
		if err != nil {
			return err
		}
		defer cl.Close()
		got, err := drain(cl)
		if err != nil {
			return err
		}
		return verify(got)
	}()
	result("d-consume", err, fmt.Sprintf("%d records match", n))

	// e: consumer group subscribe + commit
	err = func() error {
		group := topic + "-group"
		cl, err := kgo.NewClient(append(opts, kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit())...)
		if err != nil {
			return err
		}
		defer cl.Close()
		got, err := drain(cl)
		if err != nil {
			return err
		}
		if err := verify(got); err != nil {
			return err
		}
		if err := cl.CommitUncommittedOffsets(ctx()); err != nil {
			return err
		}
		offs, err := adm.FetchOffsets(ctx(), group)
		if err != nil {
			return err
		}
		var sum int64
		offs.Each(func(o kadm.OffsetResponse) { sum += o.At })
		if sum != n {
			return fmt.Errorf("committed offsets sum to %d", sum)
		}
		return nil
	}()
	result("e-group", err, "committed")
}
