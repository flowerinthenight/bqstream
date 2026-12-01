package bqstream

import (
	"context"
	"fmt"
	"log"
	"os"
	"runtime"
	"sync"
	"sync/atomic"

	"cloud.google.com/go/bigquery"
)

type Option interface {
	Apply(*BqStream)
}

type withLogger struct{ l *log.Logger }

func (w withLogger) Apply(o *BqStream) { o.logger = w.l }

func WithLogger(v *log.Logger) Option { return withLogger{v} }

type BqStream struct {
	logger    *log.Logger
	projectId string
	region    string
	dataset   string
	table     string
	client    *bigquery.Client
	inserter  *bigquery.Inserter
	started   int32
	wq        chan interface{}
	wqdone    chan struct{}
	wqcnt     int

	// mu serializes Add's started-check-and-send against Close's channel
	// close, so Add never sends on a closed channel.
	mu sync.RWMutex

	// put writes one batch; set by Start (overridable in tests).
	put func(context.Context, interface{}) error

	// closeClient releases the underlying client; set by Start.
	closeClient func() error
}

func (v *BqStream) worker(id int) {
	defer func() {
		v.logger.Printf("worker %v stopped", id)
		v.wqdone <- struct{}{}
	}()

	for j := range v.wq {
		err := v.put(context.Background(), j)
		if err != nil {
			v.logger.Printf("bqstream.Put failed: %v", err)
		}
	}
}

// Add puts records to the streamer. It expects a slice of structs that implements
// the bigquery.ValueSaver interface.
// Add is safe to call concurrently with Close; records added after Close has
// started are dropped.
func (v *BqStream) Add(txns interface{}) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if atomic.LoadInt32(&v.started) != 1 {
		return
	}

	v.wq <- txns
}

type StartInput struct {
	StreamCount int
}

// Start sets up the streaming goroutines. Use the Add() function to write streaming data.
func (v *BqStream) Start(ctx context.Context, in ...StartInput) error {
	var err error
	v.client, err = bigquery.NewClient(ctx, v.projectId)
	if err != nil {
		return fmt.Errorf("bigquery.NewClient failed: %w", err)
	}

	v.inserter = v.client.Dataset(v.dataset).Table(v.table).Inserter()
	v.put = func(ctx context.Context, src interface{}) error { return v.inserter.Put(ctx, src) }
	v.closeClient = v.client.Close
	v.startWorkers(in...)
	return nil
}

func (v *BqStream) startWorkers(in ...StartInput) {
	if len(in) > 0 {
		if in[0].StreamCount > 0 {
			v.wqcnt = in[0].StreamCount
		}
	}

	v.logger.Printf("starting %v worker(s) for bqstream", v.wqcnt)

	v.wq = make(chan interface{}, v.wqcnt)
	v.wqdone = make(chan struct{}, v.wqcnt)
	for i := 0; i < v.wqcnt; i++ {
		go v.worker(i)
	}

	atomic.StoreInt32(&v.started, 1)
}

// Close stops accepting new records, waits for the workers to write all queued
// records, then closes the BigQuery connection.
func (v *BqStream) Close() {
	v.mu.Lock()
	if atomic.LoadInt32(&v.started) != 1 {
		v.mu.Unlock()
		return
	}

	atomic.StoreInt32(&v.started, 0)
	close(v.wq) // no Add can be mid-send here since we hold the write lock
	v.mu.Unlock()

	// Workers drain whatever is still queued, then exit.
	for i := 0; i < v.wqcnt; i++ {
		<-v.wqdone
	}

	// Only close the client after all pending Puts have finished.
	if v.closeClient != nil {
		v.closeClient()
	}
}

// New returns a BigQuery streaming object.
func New(project, region, dataset, table string, opts ...Option) *BqStream {
	v := &BqStream{
		projectId: project,
		region:    region,
		dataset:   dataset,
		table:     table,
		wqcnt:     runtime.NumCPU(),
	}

	for _, opt := range opts {
		opt.Apply(v)
	}

	if v.logger == nil {
		v.logger = log.New(os.Stdout, "[bqstream] ", 0)
	}

	return v
}
