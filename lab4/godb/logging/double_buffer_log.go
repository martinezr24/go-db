package logging

import (
	"fmt"
	"os"
	"sync"
	"time"

	"mit.edu/dsg/godb/storage"
)

const (
	flushInterval = 5 * time.Millisecond
	logBufferSize = 1 << 20
)

type DoubleBufferLogManager struct {
	mu           sync.Mutex
	cond         *sync.Cond
	file         *os.File
	front        []byte
	back         []byte
	frontStart   storage.LSN
	backStart    storage.LSN
	nextLSN      storage.LSN
	flushedUntil storage.LSN
	flushing     bool
	closed       bool
	closeDone    chan struct{}
	flushErr     error
	closeErr     error
	closeOnce    sync.Once
}

func NewDoubleBufferLogManager(logPath string) (*DoubleBufferLogManager, error) {
	file, err := os.OpenFile(logPath, os.O_CREATE|os.O_RDWR, 0666)
	if err != nil {
		return nil, err
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}

	lm := &DoubleBufferLogManager{
		file:         file,
		front:        make([]byte, 0, logBufferSize),
		back:         make([]byte, 0, logBufferSize),
		nextLSN:      storage.LSN(info.Size()),
		flushedUntil: storage.LSN(info.Size()),
		closeDone:    make(chan struct{}),
	}
	lm.cond = sync.NewCond(&lm.mu)
	go lm.flushLoop()
	return lm, nil
}

func (lm *DoubleBufferLogManager) Append(record storage.LogRecord) (storage.LSN, error) {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	if lm.closed {
		return 0, fmt.Errorf("log manager is closed")
	}
	if lm.flushErr != nil {
		return 0, lm.flushErr
	}

	size := record.Size()
	if size <= 0 {
		return 0, fmt.Errorf("cannot append an empty log record")
	}

	lsn := lm.nextLSN

	if size > logBufferSize {
		for lm.flushing || len(lm.front) != 0 || len(lm.back) != 0 {
			if lm.closed {
				return 0, fmt.Errorf("log manager is closed")
			}
			lm.cond.Wait()
		}
		if lm.flushErr != nil {
			return 0, lm.flushErr
		}
		buf := make([]byte, size)
		record.WriteToLog(buf)
		lm.back = buf
		lm.backStart = lsn
		lm.nextLSN += storage.LSN(size)
		lm.cond.Broadcast()
		return lsn, nil
	}

	for len(lm.front)+size > cap(lm.front) {
		if len(lm.back) == 0 {
			lm.back = lm.front
			lm.backStart = lm.frontStart
			lm.front = make([]byte, 0, logBufferSize)
			lm.frontStart = lm.nextLSN
			lm.cond.Broadcast()
		} else {
			lm.cond.Wait()
			continue
		}
	}

	if len(lm.front) == 0 {
		lm.frontStart = lsn
	}
	start := len(lm.front)
	lm.front = lm.front[:start+size]
	record.WriteToLog(lm.front[start:])
	lm.nextLSN += storage.LSN(size)

	if len(lm.front) >= logBufferSize && len(lm.back) == 0 {
		lm.back = lm.front
		lm.backStart = lm.frontStart
		lm.front = make([]byte, 0, logBufferSize)
		lm.frontStart = lm.nextLSN
		lm.cond.Broadcast()
	}
	return lsn, nil
}

func (lm *DoubleBufferLogManager) WaitUntilFlushed(lsn storage.LSN) error {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	for lm.flushedUntil <= lsn && !lm.closed && lm.flushErr == nil {
		lm.cond.Wait()
	}
	return lm.flushErr
}

func (lm *DoubleBufferLogManager) Close() error {
	lm.mu.Lock()
	if lm.closed {
		done := lm.closeDone
		lm.mu.Unlock()
		<-done
		lm.mu.Lock()
		err := lm.closeErr
		lm.mu.Unlock()
		return err
	}

	lm.closed = true
	if len(lm.front) != 0 {
		if len(lm.back) == 0 {
			lm.back = lm.front
			lm.backStart = lm.frontStart
			lm.front = make([]byte, 0, logBufferSize)
		}
	}
	lm.cond.Broadcast()
	lm.mu.Unlock()

	<-lm.closeDone

	lm.mu.Lock()
	err := lm.closeErr
	lm.mu.Unlock()
	return err
}

func (lm *DoubleBufferLogManager) Iterator(startLSN storage.LSN) (storage.LogIterator, error) {
	return NewLogFileIterator(lm.file.Name(), startLSN)
}

func (lm *DoubleBufferLogManager) FlushedUntil() storage.LSN {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return lm.flushedUntil
}

func (lm *DoubleBufferLogManager) flushLoop() {
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	for {
		lm.mu.Lock()

		if len(lm.back) != 0 {
			pending := lm.back
			pendingStart := lm.backStart
			lm.back = make([]byte, 0, logBufferSize)
			lm.flushing = true
			lm.mu.Unlock()

			n, err := lm.file.WriteAt(pending, int64(pendingStart))
			if err == nil && n != len(pending) {
				err = fmt.Errorf("short WAL write: wrote %d of %d bytes", n, len(pending))
			}
			if err == nil {
				err = lm.file.Sync()
			}

			lm.mu.Lock()
			lm.flushing = false
			if err != nil {
				if lm.flushErr == nil {
					lm.flushErr = err
				}
			} else {
				end := pendingStart + storage.LSN(len(pending))
				if end > lm.flushedUntil {
					lm.flushedUntil = end
				}
			}
			lm.cond.Broadcast()
			lm.mu.Unlock()
			continue
		}

		if lm.closed && len(lm.front) != 0 {
			lm.back = lm.front
			lm.backStart = lm.frontStart
			lm.front = make([]byte, 0, logBufferSize)
			lm.cond.Broadcast()
			lm.mu.Unlock()
			continue
		}

		if lm.closed && len(lm.front) == 0 && len(lm.back) == 0 && !lm.flushing {
			lm.closeErr = lm.flushErr
			lm.closeOnce.Do(func() {
				lm.closeErr = lm.file.Close()
				if lm.closeErr == nil {
					lm.closeErr = lm.flushErr
				}
				close(lm.closeDone)
			})
			lm.mu.Unlock()
			return
		}
		lm.mu.Unlock()

		select {
		case <-ticker.C:
			lm.mu.Lock()
			if !lm.closed && len(lm.back) == 0 && len(lm.front) != 0 {
				lm.back = lm.front
				lm.backStart = lm.frontStart
				lm.front = make([]byte, 0, logBufferSize)
				lm.cond.Broadcast()
			}
			lm.mu.Unlock()
		case <-time.After(time.Millisecond):
		}
	}
}
