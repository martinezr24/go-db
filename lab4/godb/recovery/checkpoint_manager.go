package recovery

import (
	"encoding/binary"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"mit.edu/dsg/godb/common"
	"mit.edu/dsg/godb/storage"
	"mit.edu/dsg/godb/transaction"
)

// CheckpointManager periodically writes fuzzy checkpoints to disk.
// This advances the starting point of recovery's Analysis scan, bounding
// how far back Redo must replay in the event of a crash.
type CheckpointManager struct {
	logManager         storage.LogManager
	bufferPool         *storage.BufferPool
	transactionManager *transaction.TransactionManager
	checkpointPath     string
	interval           time.Duration

	mu            sync.Mutex
	checkpointMu  sync.Mutex
	truncationLSN storage.LSN
	stopCh        chan struct{}
	doneCh        chan struct{}
	started       bool
	stopped       bool
}

// NewCheckpointManager creates a new CheckpointManager.
// checkpointPath is the directory where the master record file is written.
func NewCheckpointManager(
	logManager storage.LogManager,
	bufferPool *storage.BufferPool,
	transactionManager *transaction.TransactionManager,
	checkpointPath string,
	interval time.Duration,
) *CheckpointManager {
	if logManager == nil || bufferPool == nil || transactionManager == nil {
		panic("checkpoint manager requires a log manager, buffer pool, and transaction manager")
	}
	if interval <= 0 {
		panic("checkpoint manager interval must be positive")
	}
	return &CheckpointManager{
		logManager:         logManager,
		bufferPool:         bufferPool,
		transactionManager: transactionManager,
		checkpointPath:     checkpointPath,
		interval:           interval,
		stopCh:             make(chan struct{}),
		doneCh:             make(chan struct{}),
	}
}

// Start launches a background goroutine that checkpoints every interval until stopped.
func (cm *CheckpointManager) Start() {
	cm.mu.Lock()
	if cm.started || cm.stopped {
		cm.mu.Unlock()
		return
	}
	cm.started = true
	cm.mu.Unlock()

	go cm.run()
}

// Stop signals the background goroutine to shut down and blocks until complete
func (cm *CheckpointManager) Stop() {
	cm.mu.Lock()
	if !cm.stopped {
		cm.stopped = true
		if cm.started {
			close(cm.stopCh)
		} else {
			close(cm.doneCh)
		}
	}
	cm.mu.Unlock()

	<-cm.doneCh
}

// Checkpoint writes a fuzzy checkpoint and returns the truncation LSN — the
// earliest LSN that recovery must scan from. The truncation LSN is also stored
// internally and accessible via TruncationLSN() for future log truncation.
func (cm *CheckpointManager) Checkpoint() (storage.LSN, error) {
	cm.checkpointMu.Lock()
	defer cm.checkpointMu.Unlock()

	beginRecord := storage.NewBeginCheckpointRecord(make([]byte, storage.BeginCheckpointRecordSize()))
	beginLSN, err := cm.logManager.Append(beginRecord)
	if err != nil {
		return 0, fmt.Errorf("append begin-checkpoint record: %w", err)
	}

	att := cm.transactionManager.GetActiveTransactionsSnapshot()
	dpt := cm.bufferPool.GetDirtyPageTableSnapshot()
	payload, err := encodeCheckpointData(att, dpt)
	if err != nil {
		return 0, err
	}

	endRecord := storage.NewEndCheckpointRecord(
		make([]byte, storage.EndCheckpointRecordSize(len(payload))),
		len(payload),
	)
	copy(endRecord.CheckpointData(), payload)
	endLSN, err := cm.logManager.Append(endRecord)
	if err != nil {
		return 0, fmt.Errorf("append end-checkpoint record: %w", err)
	}
	if err := cm.logManager.WaitUntilFlushed(endLSN); err != nil {
		return 0, fmt.Errorf("flush end-checkpoint record: %w", err)
	}

	if err := os.MkdirAll(cm.checkpointPath, 0755); err != nil {
		return 0, fmt.Errorf("create checkpoint directory: %w", err)
	}
	if err := writeMasterRecord(cm.checkpointPath, beginLSN); err != nil {
		return 0, fmt.Errorf("write master checkpoint record: %w", err)
	}

	truncationLSN := beginLSN
	for _, entry := range att {
		if entry.StartLSN < truncationLSN {
			truncationLSN = entry.StartLSN
		}
	}
	for _, recoveryLSN := range dpt {
		if recoveryLSN < truncationLSN {
			truncationLSN = recoveryLSN
		}
	}

	cm.mu.Lock()
	cm.truncationLSN = truncationLSN
	cm.mu.Unlock()
	return truncationLSN, nil
}

// TruncationLSN returns the truncation LSN from the most recent successful checkpoint.
// The log manager can safely discard records before this LSN.
func (cm *CheckpointManager) TruncationLSN() storage.LSN {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.truncationLSN
}

func (cm *CheckpointManager) run() {
	defer close(cm.doneCh)

	ticker := time.NewTicker(cm.interval)
	defer ticker.Stop()

	for {
		select {
		case <-cm.stopCh:
			return
		case <-ticker.C:
			if _, err := cm.Checkpoint(); err != nil {
				log.Printf("checkpoint manager: checkpoint: %v", err)
			}
		}
	}
}

func encodeCheckpointData(att []transaction.ATTEntry, dpt map[common.PageID]storage.LSN) ([]byte, error) {
	if uint64(len(att)) > math.MaxUint32 || uint64(len(dpt)) > math.MaxUint32 {
		return nil, fmt.Errorf("checkpoint table exceeds maximum entry count")
	}
	payloadSize := uint64(8) + uint64(len(att))*16 + uint64(len(dpt))*16
	if payloadSize+uint64(storage.EndCheckpointRecordSize(0)) > math.MaxUint16 {
		return nil, fmt.Errorf("checkpoint record exceeds maximum log record size")
	}

	payload := make([]byte, int(payloadSize))
	offset := 0
	binary.LittleEndian.PutUint32(payload[offset:], uint32(len(att)))
	offset += 4

	sort.Slice(att, func(i, j int) bool { return att[i].ID < att[j].ID })
	for _, entry := range att {
		binary.LittleEndian.PutUint64(payload[offset:], uint64(entry.ID))
		offset += 8
		binary.LittleEndian.PutUint64(payload[offset:], uint64(entry.StartLSN))
		offset += 8
	}

	binary.LittleEndian.PutUint32(payload[offset:], uint32(len(dpt)))
	offset += 4
	pageIDs := make([]common.PageID, 0, len(dpt))
	for pageID := range dpt {
		pageIDs = append(pageIDs, pageID)
	}
	sort.Slice(pageIDs, func(i, j int) bool {
		if pageIDs[i].Oid != pageIDs[j].Oid {
			return pageIDs[i].Oid < pageIDs[j].Oid
		}
		return pageIDs[i].PageNum < pageIDs[j].PageNum
	})
	for _, pageID := range pageIDs {
		binary.LittleEndian.PutUint32(payload[offset:], uint32(pageID.Oid))
		offset += 4
		binary.LittleEndian.PutUint32(payload[offset:], uint32(pageID.PageNum))
		offset += 4
		binary.LittleEndian.PutUint64(payload[offset:], uint64(dpt[pageID]))
		offset += 8
	}
	return payload, nil
}

func writeMasterRecord(directory string, beginLSN storage.LSN) error {
	masterRecord := make([]byte, 8)
	binary.LittleEndian.PutUint64(masterRecord, uint64(beginLSN))

	file, err := os.CreateTemp(directory, ".checkpoint-*")
	if err != nil {
		return err
	}
	tempPath := file.Name()
	defer os.Remove(tempPath)

	n, err := file.Write(masterRecord)
	if err == nil && n != len(masterRecord) {
		err = fmt.Errorf("short master record write: wrote %d of %d bytes", n, len(masterRecord))
	}
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}

	if err := os.Rename(tempPath, filepath.Join(directory, MasterRecordFileName)); err != nil {
		return err
	}
	dir, err := os.Open(directory)
	if err != nil {
		return err
	}
	if err := dir.Sync(); err != nil {
		dir.Close()
		return err
	}
	return dir.Close()
}
