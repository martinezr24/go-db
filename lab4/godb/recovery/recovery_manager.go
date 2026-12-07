package recovery

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"

	"mit.edu/dsg/godb/catalog"
	"mit.edu/dsg/godb/common"
	"mit.edu/dsg/godb/execution"
	"mit.edu/dsg/godb/indexing"
	"mit.edu/dsg/godb/storage"
	"mit.edu/dsg/godb/transaction"
)

// MasterRecordFileName is the file used to bootstrap recovery.
// Currently, it stores the LSN of the last CheckpointBegin record.
// In the future, this can be expanded to store indexing snapshots or other metadata.
const MasterRecordFileName = "checkpoint.dat"

// RecoveryManager implements the ARIES recovery protocol.
// It coordinates interactions between the Log Manager, Buffer Pool, and Transaction Manager
// to ensure database consistency and durability in the event of a crash.
type RecoveryManager struct {
	logManager         storage.LogManager
	bufferPool         *storage.BufferPool
	transactionManager *transaction.TransactionManager
	checkpointPath     string
	catalog            *catalog.Catalog
	indexManager       *indexing.IndexManager
	tableManager       *execution.TableManager

	// Add more fields
}

type checkpointSnapshot struct {
	activeTransactions map[common.TransactionID]storage.LSN
	dirtyPages         map[common.PageID]storage.LSN
}

func decodeCheckpointData(data []byte) (checkpointSnapshot, error) {
	snapshot := checkpointSnapshot{
		activeTransactions: make(map[common.TransactionID]storage.LSN),
		dirtyPages:         make(map[common.PageID]storage.LSN),
	}
	if len(data) < 8 {
		return checkpointSnapshot{}, fmt.Errorf("checkpoint payload too short")
	}

	offset := 0
	numATT := uint64(binary.LittleEndian.Uint32(data[offset:]))
	offset += 4
	if numATT > uint64((len(data)-offset)/16) {
		return checkpointSnapshot{}, fmt.Errorf("checkpoint ATT exceeds payload")
	}
	for i := uint64(0); i < numATT; i++ {
		txnID := common.TransactionID(binary.LittleEndian.Uint64(data[offset:]))
		offset += 8
		startLSN := storage.LSN(binary.LittleEndian.Uint64(data[offset:]))
		offset += 8
		snapshot.activeTransactions[txnID] = startLSN
	}

	if len(data)-offset < 4 {
		return checkpointSnapshot{}, fmt.Errorf("checkpoint payload missing DPT count")
	}
	numDPT := uint64(binary.LittleEndian.Uint32(data[offset:]))
	offset += 4
	if numDPT > uint64((len(data)-offset)/16) {
		return checkpointSnapshot{}, fmt.Errorf("checkpoint DPT exceeds payload")
	}
	for i := uint64(0); i < numDPT; i++ {
		pageID := common.PageID{
			Oid:     common.ObjectID(binary.LittleEndian.Uint32(data[offset:])),
			PageNum: int32(binary.LittleEndian.Uint32(data[offset+4:])),
		}
		offset += 8
		recoveryLSN := storage.LSN(binary.LittleEndian.Uint64(data[offset:]))
		offset += 8
		snapshot.dirtyPages[pageID] = recoveryLSN
	}
	if offset != len(data) {
		return checkpointSnapshot{}, fmt.Errorf("checkpoint payload contains trailing bytes")
	}
	return snapshot, nil
}

// NewRecoveryManager initializes a new RecoveryManager.
func NewRecoveryManager(
	logManager storage.LogManager,
	bufferPool *storage.BufferPool,
	transactionManager *transaction.TransactionManager,
	logPath string,
	catalog *catalog.Catalog,
	tableManager *execution.TableManager,
	indexManager *indexing.IndexManager) *RecoveryManager {
	return &RecoveryManager{
		logManager:         logManager,
		bufferPool:         bufferPool,
		transactionManager: transactionManager,
		checkpointPath:     logPath,
		catalog:            catalog,
		tableManager:       tableManager,
		indexManager:       indexManager,
	}
}

// Recover performs the ARIES recovery protocol upon a crash.
func (rm *RecoveryManager) Recover() error {
	checkpointLSN, err := rm.readCheckpointLSN()
	if err != nil {
		return err
	}

	var maxTxnID common.TransactionID
	if checkpointLSN > 0 {
		maxTxnID, err = rm.maxTransactionIDBefore(checkpointLSN)
		if err != nil {
			return err
		}
	}

	analysisIter, err := rm.logManager.Iterator(checkpointLSN)
	if err != nil {
		return fmt.Errorf("open WAL for analysis: %w", err)
	}

	activeTransactions := make(map[common.TransactionID]storage.LSN)
	completedTransactions := make(map[common.TransactionID]struct{})
	dirtyPages := make(map[common.PageID]storage.LSN)
	var lastRecordLSN storage.LSN = -1

	for analysisIter.Next() {
		record := analysisIter.CurrentRecord()
		recordLSN := analysisIter.CurrentLSN()
		if recordLSN > lastRecordLSN {
			lastRecordLSN = recordLSN
		}

		recordType := record.RecordType()
		if recordType != storage.LogBeginCheckpoint && recordType != storage.LogEndCheckpoint {
			if txnID := record.TxnID(); txnID > maxTxnID {
				maxTxnID = txnID
			}
		}

		switch recordType {
		case storage.LogBeginTransaction:
			activeTransactions[record.TxnID()] = recordLSN
		case storage.LogCommit, storage.LogAbort:
			txnID := record.TxnID()
			delete(activeTransactions, txnID)
			completedTransactions[txnID] = struct{}{}
		case storage.LogInsert, storage.LogUpdate, storage.LogDelete,
			storage.LogInsertCLR, storage.LogUpdateCLR, storage.LogDeleteCLR:
			pageID := record.RID().PageID
			if recLSN, exists := dirtyPages[pageID]; !exists || recordLSN < recLSN {
				dirtyPages[pageID] = recordLSN
			}
		case storage.LogEndCheckpoint:
			snapshot, err := decodeCheckpointData(record.CheckpointData())
			if err != nil {
				_ = analysisIter.Close()
				return fmt.Errorf("decode end-checkpoint at LSN %d: %w", recordLSN, err)
			}
			for txnID, startLSN := range snapshot.activeTransactions {
				if _, completed := completedTransactions[txnID]; completed {
					continue
				}
				if _, alreadySeen := activeTransactions[txnID]; !alreadySeen {
					activeTransactions[txnID] = startLSN
				}
				if txnID > maxTxnID {
					maxTxnID = txnID
				}
			}
			for pageID, recLSN := range snapshot.dirtyPages {
				if current, exists := dirtyPages[pageID]; !exists || recLSN < current {
					dirtyPages[pageID] = recLSN
				}
			}
		}
	}
	if err := analysisIter.Error(); err != nil {
		_ = analysisIter.Close()
		return fmt.Errorf("scan WAL during analysis: %w", err)
	}
	if err := analysisIter.Close(); err != nil {
		return fmt.Errorf("close WAL analysis iterator: %w", err)
	}

	rm.transactionManager.EnsureNextTxnID(maxTxnID)

	txnIDs := make([]common.TransactionID, 0, len(activeTransactions))
	for txnID := range activeTransactions {
		txnIDs = append(txnIDs, txnID)
	}
	sort.Slice(txnIDs, func(i, j int) bool { return txnIDs[i] < txnIDs[j] })

	survivors := make(map[common.TransactionID]*transaction.TransactionContext, len(txnIDs))
	for _, txnID := range txnIDs {
		survivors[txnID] = rm.transactionManager.RestartTransactionForRecovery(txnID)
	}

	var redoStartLSN storage.LSN
	hasRedoStart := false
	setRedoStart := func(lsn storage.LSN) {
		if !hasRedoStart || lsn < redoStartLSN {
			redoStartLSN = lsn
			hasRedoStart = true
		}
	}
	for _, recLSN := range dirtyPages {
		setRedoStart(recLSN)
	}
	for _, startLSN := range activeTransactions {
		setRedoStart(startLSN)
	}

	if hasRedoStart && lastRecordLSN >= redoStartLSN {
		redoIter, err := rm.logManager.Iterator(redoStartLSN)
		if err != nil {
			return fmt.Errorf("open WAL for redo: %w", err)
		}
		for redoIter.Next() {
			record := redoIter.CurrentRecord()
			recordLSN := redoIter.CurrentLSN()
			if recordLSN > lastRecordLSN {
				break
			}

			recordType := record.RecordType()
			if recordType != storage.LogBeginCheckpoint && recordType != storage.LogEndCheckpoint {
				txnID := record.TxnID()
				if txn, active := survivors[txnID]; active && recordLSN >= activeTransactions[txnID] {
					txn.BufferRecordForRecovery(record)
				}
			}

			if !isPageUpdateRecord(recordType) {
				continue
			}
			pageID := record.RID().PageID
			recLSN, inDPT := dirtyPages[pageID]
			if !inDPT || recordLSN < recLSN {
				continue
			}
			if err := rm.redoPageRecord(record, recordLSN); err != nil {
				_ = redoIter.Close()
				return fmt.Errorf("redo record at LSN %d: %w", recordLSN, err)
			}
		}
		if err := redoIter.Error(); err != nil {
			_ = redoIter.Close()
			return fmt.Errorf("scan WAL during redo: %w", err)
		}
		if err := redoIter.Close(); err != nil {
			return fmt.Errorf("close WAL redo iterator: %w", err)
		}
	}

	for _, txnID := range txnIDs {
		if err := rm.transactionManager.Abort(survivors[txnID]); err != nil {
			return fmt.Errorf("undo transaction %d during recovery: %w", txnID, err)
		}
	}

	if err := rebuildIndexes(rm.catalog, rm.tableManager, rm.indexManager); err != nil {
		return fmt.Errorf("rebuild indexes after recovery: %w", err)
	}
	return nil
}

func (rm *RecoveryManager) readCheckpointLSN() (storage.LSN, error) {
	data, err := os.ReadFile(filepath.Join(rm.checkpointPath, MasterRecordFileName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("read master checkpoint record: %w", err)
	}
	if len(data) != 8 {
		return 0, fmt.Errorf("master checkpoint record must be 8 bytes, got %d", len(data))
	}
	rawLSN := binary.LittleEndian.Uint64(data)
	if rawLSN > math.MaxInt64 {
		return 0, fmt.Errorf("master checkpoint LSN out of range: %d", rawLSN)
	}
	return storage.LSN(rawLSN), nil
}

func (rm *RecoveryManager) maxTransactionIDBefore(beforeLSN storage.LSN) (common.TransactionID, error) {
	iter, err := rm.logManager.Iterator(0)
	if err != nil {
		return 0, fmt.Errorf("open WAL to find transaction ID high-water mark: %w", err)
	}
	var maxTxnID common.TransactionID
	for iter.Next() {
		if iter.CurrentLSN() >= beforeLSN {
			break
		}
		record := iter.CurrentRecord()
		if record.RecordType() == storage.LogBeginCheckpoint || record.RecordType() == storage.LogEndCheckpoint {
			continue
		}
		if txnID := record.TxnID(); txnID > maxTxnID {
			maxTxnID = txnID
		}
	}
	if err := iter.Error(); err != nil {
		_ = iter.Close()
		return 0, fmt.Errorf("scan WAL for transaction ID high-water mark: %w", err)
	}
	if err := iter.Close(); err != nil {
		return 0, fmt.Errorf("close transaction ID scan iterator: %w", err)
	}
	return maxTxnID, nil
}

func isPageUpdateRecord(recordType storage.LogRecordType) bool {
	switch recordType {
	case storage.LogInsert, storage.LogUpdate, storage.LogDelete,
		storage.LogInsertCLR, storage.LogUpdateCLR, storage.LogDeleteCLR:
		return true
	default:
		return false
	}
}

func (rm *RecoveryManager) redoPageRecord(record storage.LogRecord, recordLSN storage.LSN) error {
	rid := record.RID()
	frame, err := rm.bufferPool.GetPage(rid.PageID)
	if err != nil {
		return err
	}

	frame.PageLatch.Lock()
	if frame.LSN() >= recordLSN {
		frame.PageLatch.Unlock()
		rm.bufferPool.UnpinPage(frame, false)
		return nil
	}

	page := frame.AsHeapPage()
	if page.NumSlots() == 0 {
		table, err := rm.tableManager.GetTable(rid.PageID.Oid)
		if err != nil {
			frame.PageLatch.Unlock()
			rm.bufferPool.UnpinPage(frame, false)
			return fmt.Errorf("find table for page %v: %w", rid.PageID, err)
		}
		storage.InitializeHeapPage(table.StorageSchema(), frame)
		page = frame.AsHeapPage()
	}
	if rid.Slot < 0 || int(rid.Slot) >= page.NumSlots() {
		frame.PageLatch.Unlock()
		rm.bufferPool.UnpinPage(frame, false)
		return fmt.Errorf("record ID %v has a slot outside the page", rid)
	}

	tuple := page.AccessTuple(rid)
	switch record.RecordType() {
	case storage.LogInsert:
		if len(tuple) != len(record.AfterImage()) {
			frame.PageLatch.Unlock()
			rm.bufferPool.UnpinPage(frame, false)
			return fmt.Errorf("insert image size %d does not match tuple size %d", len(record.AfterImage()), len(tuple))
		}
		page.MarkAllocated(rid, true)
		page.MarkDeleted(rid, false)
		copy(tuple, record.AfterImage())
	case storage.LogInsertCLR:
		page.MarkDeleted(rid, true)
	case storage.LogUpdate, storage.LogUpdateCLR:
		if !page.IsAllocated(rid) || len(tuple) != len(record.AfterImage()) {
			frame.PageLatch.Unlock()
			rm.bufferPool.UnpinPage(frame, false)
			return fmt.Errorf("update record ID %v does not identify an allocated tuple of the expected size", rid)
		}
		copy(tuple, record.AfterImage())
	case storage.LogDelete:
		if !page.IsAllocated(rid) {
			frame.PageLatch.Unlock()
			rm.bufferPool.UnpinPage(frame, false)
			return fmt.Errorf("delete record ID %v does not identify an allocated tuple", rid)
		}
		page.MarkDeleted(rid, true)
	case storage.LogDeleteCLR:
		if !page.IsAllocated(rid) {
			frame.PageLatch.Unlock()
			rm.bufferPool.UnpinPage(frame, false)
			return fmt.Errorf("delete CLR record ID %v does not identify an allocated tuple", rid)
		}
		page.MarkDeleted(rid, false)
	default:
		frame.PageLatch.Unlock()
		rm.bufferPool.UnpinPage(frame, false)
		return fmt.Errorf("record type %s cannot be redone on a page", record.RecordType())
	}

	frame.MonotonicallyUpdateLSN(recordLSN)
	frame.PageLatch.Unlock()
	rm.bufferPool.UnpinPage(frame, true)
	return nil
}
