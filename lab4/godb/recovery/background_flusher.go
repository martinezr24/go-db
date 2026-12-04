package recovery

import (
	"log"
	"sync"
	"time"

	"mit.edu/dsg/godb/storage"
)

// BackgroundFlusher is a standalone component responsible for periodically
// flushing dirty pages from the BufferPool to disk.
// This helps keep the Checkpoint/recovery time bounded.
type BackgroundFlusher struct {
	bufferPool *storage.BufferPool
	interval   time.Duration
	stopCh     chan struct{}
	doneCh     chan struct{}
	mu         sync.Mutex
	started    bool
	stopped    bool
}

// NewBackgroundFlusher creates a new flusher instance.
func NewBackgroundFlusher(bp *storage.BufferPool, interval time.Duration) *BackgroundFlusher {
	if bp == nil {
		panic("background flusher requires a buffer pool")
	}
	if interval <= 0 {
		panic("background flusher interval must be positive")
	}
	return &BackgroundFlusher{
		bufferPool: bp,
		interval:   interval,
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
}

// Start initiates background flushing every interval.
func (bf *BackgroundFlusher) Start() {
	bf.mu.Lock()
	if bf.started || bf.stopped {
		bf.mu.Unlock()
		return
	}
	bf.started = true
	bf.mu.Unlock()

	go bf.run()
}

// Stop signals the flusher to shut down and blocks until complete.
func (bf *BackgroundFlusher) Stop() {
	bf.mu.Lock()
	if !bf.stopped {
		bf.stopped = true
		if bf.started {
			close(bf.stopCh)
		} else {
			close(bf.doneCh)
		}
	}
	bf.mu.Unlock()

	<-bf.doneCh
}

func (bf *BackgroundFlusher) run() {
	defer close(bf.doneCh)

	ticker := time.NewTicker(bf.interval)
	defer ticker.Stop()

	for {
		select {
		case <-bf.stopCh:
			return
		case <-ticker.C:
			if err := bf.bufferPool.FlushAllPages(); err != nil {
				log.Printf("background flusher: flush all pages: %v", err)
			}
		}
	}
}
