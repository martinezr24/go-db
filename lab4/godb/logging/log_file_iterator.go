package logging

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"mit.edu/dsg/godb/storage"
)

type LogFileIterator struct {
	file       *os.File
	reader     *bufio.Reader
	currentLSN storage.LSN
	nextLSN    storage.LSN
	current    storage.LogRecord
	err        error
}

func NewLogFileIterator(path string, startLSN storage.LSN) (*LogFileIterator, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	if startLSN < 0 {
		file.Close()
		return nil, errors.New("start LSN must be non-negative")
	}
	if _, err := file.Seek(int64(startLSN), io.SeekStart); err != nil {
		file.Close()
		return nil, err
	}
	return &LogFileIterator{
		file:       file,
		reader:     bufio.NewReader(file),
		currentLSN: startLSN,
		nextLSN:    startLSN,
	}, nil
}

func (iter *LogFileIterator) Next() bool {
	if iter.err != nil {
		return false
	}

	sizeBuf := make([]byte, 2)
	n, err := io.ReadFull(iter.reader, sizeBuf)
	if err != nil {
		return false
	}
	if n != 2 {
		return false
	}

	recordSize := int(binary.LittleEndian.Uint16(sizeBuf))
	if recordSize == 0 {
		return false
	}
	if recordSize < 8 {
		return false
	}

	data := make([]byte, recordSize)
	copy(data[:2], sizeBuf)
	n, err = io.ReadFull(iter.reader, data[2:])
	if err != nil {
		return false
	}
	if n != len(data)-2 {
		return false
	}

	record, err := storage.AsVerifiedLogRecord(data)
	if err != nil {
		if errors.Is(err, storage.ErrCorruptedLogRecord) {
			return false
		}
		iter.err = err
		return false
	}
	recordLSN := iter.nextLSN
	iter.current = record
	iter.currentLSN = recordLSN
	iter.nextLSN += storage.LSN(recordSize)
	return true
}

func (iter *LogFileIterator) CurrentRecord() storage.LogRecord {
	return iter.current
}

func (iter *LogFileIterator) CurrentLSN() storage.LSN {
	return iter.currentLSN
}

func (iter *LogFileIterator) Error() error {
	return iter.err
}

func (iter *LogFileIterator) Close() error {
	return iter.file.Close()
}
