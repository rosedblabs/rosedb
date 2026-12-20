package rosedb

import (
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/rosedblabs/rosedb/v2/utils"
	"github.com/rosedblabs/wal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func destroyDB(db *DB) {
	_ = db.Close()
	_ = os.RemoveAll(db.options.DirPath)
	_ = os.RemoveAll(mergeDirPath(db.options.DirPath))
}

func TestBatch_Put_Normal(t *testing.T) {
	// value 128B
	batchPutAndIterate(t, 1*GB, 10000, 128)
	// value 1KB
	batchPutAndIterate(t, 1*GB, 10000, KB)
	// value 32KB
	batchPutAndIterate(t, 1*GB, 1000, 32*KB)
}

func TestBatch_Put_IncrSegmentFile(t *testing.T) {
	batchPutAndIterate(t, 64*MB, 2000, 32*KB)
	options := DefaultOptions
	options.SegmentSize = 64 * MB
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	generateData(t, db, 1, 2000, 32*KB)

	// write more data to rotate new segment file
	batch := db.NewBatch(DefaultBatchOptions)
	for i := 0; i < 1000; i++ {
		err := batch.Put(utils.GetTestKey(i*100), utils.RandomValue(32*KB))
		assert.NoError(t, err)
	}
	err = batch.Commit()
	assert.NoError(t, err)
}

func TestBatch_Get_Normal(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	batch1 := db.NewBatch(DefaultBatchOptions)
	err = batch1.Put(utils.GetTestKey(12), utils.RandomValue(128))
	assert.NoError(t, err)
	val1, err := batch1.Get(utils.GetTestKey(12))
	assert.NoError(t, err)
	assert.NotNil(t, val1)
	_ = batch1.Commit()

	generateData(t, db, 400, 500, 4*KB)

	batch2 := db.NewBatch(DefaultBatchOptions)
	err = batch2.Delete(utils.GetTestKey(450))
	assert.NoError(t, err)
	val, err := batch2.Get(utils.GetTestKey(450))
	assert.Nil(t, val)
	assert.Equal(t, ErrKeyNotFound, err)
	_ = batch2.Commit()

	// reopen
	_ = db.Close()
	db2, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db2.Close()
	}()
	assertKeyExistOrNot(t, db2, utils.GetTestKey(12), true)
	assertKeyExistOrNot(t, db2, utils.GetTestKey(450), false)
}

func TestBatch_Delete_Normal(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	err = db.Delete([]byte("not exist"))
	assert.NoError(t, err)

	generateData(t, db, 1, 100, 128)
	err = db.Delete(utils.GetTestKey(99))
	assert.NoError(t, err)

	exist, err := db.Exist(utils.GetTestKey(99))
	assert.NoError(t, err)
	assert.False(t, exist)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put(utils.GetTestKey(200), utils.RandomValue(100))
	assert.NoError(t, err)
	err = batch.Delete(utils.GetTestKey(200))
	assert.NoError(t, err)
	exist1, err := batch.Exist(utils.GetTestKey(200))
	assert.NoError(t, err)
	assert.False(t, exist1)
	_ = batch.Commit()

	// reopen
	_ = db.Close()
	db2, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db2.Close()
	}()
	assertKeyExistOrNot(t, db2, utils.GetTestKey(200), false)
}

func TestBatch_Exist_Normal(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	generateData(t, db, 1, 100, 128)
	batch := db.NewBatch(DefaultBatchOptions)
	ok1, err := batch.Exist(utils.GetTestKey(99))
	assert.NoError(t, err)
	assert.True(t, ok1)
	ok2, err := batch.Exist(utils.GetTestKey(5000))
	assert.NoError(t, err)
	assert.False(t, ok2)
	_ = batch.Commit()

	_ = db.Close()
	db2, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db2.Close()
	}()
	assertKeyExistOrNot(t, db2, utils.GetTestKey(99), true)
}

func generateData(t *testing.T, db *DB, start, end, valueLen int) {
	t.Helper()
	for ; start < end; start++ {
		err := db.Put(utils.GetTestKey(start), utils.RandomValue(valueLen))
		assert.NoError(t, err)
	}
}

func batchPutAndIterate(t *testing.T, segmentSize int64, size, valueLen int) {
	t.Helper()
	options := DefaultOptions
	options.SegmentSize = segmentSize
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(BatchOptions{})

	for i := 0; i < size; i++ {
		err := batch.Put(utils.GetTestKey(i), utils.RandomValue(valueLen))
		assert.NoError(t, err)
	}
	err = batch.Commit()
	assert.NoError(t, err)

	for i := 0; i < size; i++ {
		value, err := db.Get(utils.GetTestKey(i))
		assert.NoError(t, err)
		assert.Len(t, value, len(utils.RandomValue(valueLen)))
	}

	// reopen
	_ = db.Close()
	db2, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db2.Close()
	}()
	for i := 0; i < size; i++ {
		value, err := db2.Get(utils.GetTestKey(i))
		assert.NoError(t, err)
		assert.Len(t, value, len(utils.RandomValue(valueLen)))
	}
}

func assertKeyExistOrNot(t *testing.T, db *DB, key []byte, exist bool) {
	t.Helper()
	val, err := db.Get(key)
	if exist {
		assert.NoError(t, err)
		assert.NotNil(t, val)
	} else {
		assert.Nil(t, val)
		assert.Equal(t, ErrKeyNotFound, err)
	}
}

func TestBatch_Rollback(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	key := []byte("rosedb")
	value := []byte("val")

	batcher := db.NewBatch(DefaultBatchOptions)
	err = batcher.Put(key, value)
	assert.NoError(t, err)

	err = batcher.Rollback()
	assert.NoError(t, err)

	resp, err := db.Get(key)
	assert.Equal(t, ErrKeyNotFound, err)
	assert.Empty(t, resp)
}

func TestBatch_SetTwice(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	key := []byte("rosedb")
	value1 := []byte("val1")
	value2 := []byte("val2")
	_ = batch.Put(key, value1)
	_ = batch.Put(key, value2)

	res, err := batch.Get(key)
	assert.NoError(t, err)
	assert.Equal(t, res, value2)

	_ = batch.Commit()
	res2, err := db.Get(key)
	assert.NoError(t, err)
	assert.Equal(t, res2, value2)
}

func TestBatch_Expire(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// Test empty key
	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Expire(nil, time.Second)
	assert.Equal(t, ErrKeyIsEmpty, err)
	_ = batch.Rollback()

	// Test read-only batch
	readOnlyBatch := db.NewBatch(BatchOptions{ReadOnly: true})
	err = readOnlyBatch.Expire([]byte("key"), time.Second)
	assert.Equal(t, ErrReadOnlyBatch, err)
	_ = readOnlyBatch.Rollback()

	// Test expire key not found
	batch2 := db.NewBatch(DefaultBatchOptions)
	err = batch2.Expire([]byte("not-exist"), time.Second)
	assert.Equal(t, ErrKeyNotFound, err)
	_ = batch2.Rollback()

	// Test expire key in pendingWrites
	batch3 := db.NewBatch(DefaultBatchOptions)
	err = batch3.Put([]byte("key1"), []byte("value1"))
	assert.NoError(t, err)
	err = batch3.Expire([]byte("key1"), time.Second*10)
	assert.NoError(t, err)
	ttl, err := batch3.TTL([]byte("key1"))
	assert.NoError(t, err)
	assert.True(t, ttl > 0 && ttl <= time.Second*10)
	_ = batch3.Commit()

	// Test expire key in database
	err = db.Put([]byte("key2"), []byte("value2"))
	assert.NoError(t, err)
	batch4 := db.NewBatch(DefaultBatchOptions)
	err = batch4.Expire([]byte("key2"), time.Second*5)
	assert.NoError(t, err)
	_ = batch4.Commit()
	ttl2, err := db.TTL([]byte("key2"))
	assert.NoError(t, err)
	assert.True(t, ttl2 > 0 && ttl2 <= time.Second*5)

	// Test expire deleted key in pendingWrites
	batch5 := db.NewBatch(DefaultBatchOptions)
	err = batch5.Put([]byte("key3"), []byte("value3"))
	assert.NoError(t, err)
	err = batch5.Delete([]byte("key3"))
	assert.NoError(t, err)
	err = batch5.Expire([]byte("key3"), time.Second)
	assert.Equal(t, ErrKeyNotFound, err)
	_ = batch5.Rollback()
}

func TestBatch_TTL(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// Test empty key
	batch := db.NewBatch(DefaultBatchOptions)
	_, err = batch.TTL(nil)
	assert.Equal(t, ErrKeyIsEmpty, err)
	_ = batch.Rollback()

	// Test TTL key not found
	batch2 := db.NewBatch(DefaultBatchOptions)
	_, err = batch2.TTL([]byte("not-exist"))
	assert.Equal(t, ErrKeyNotFound, err)
	_ = batch2.Rollback()

	// Test TTL key without expiration in pendingWrites
	batch3 := db.NewBatch(DefaultBatchOptions)
	err = batch3.Put([]byte("key1"), []byte("value1"))
	assert.NoError(t, err)
	ttl, err := batch3.TTL([]byte("key1"))
	assert.NoError(t, err)
	assert.Equal(t, time.Duration(-1), ttl)
	_ = batch3.Commit()

	// Test TTL key with expiration in pendingWrites
	batch4 := db.NewBatch(DefaultBatchOptions)
	err = batch4.PutWithTTL([]byte("key2"), []byte("value2"), time.Second*10)
	assert.NoError(t, err)
	ttl2, err := batch4.TTL([]byte("key2"))
	assert.NoError(t, err)
	assert.True(t, ttl2 > 0 && ttl2 <= time.Second*10)
	_ = batch4.Commit()

	// Test TTL key without expiration in database
	err = db.Put([]byte("key3"), []byte("value3"))
	assert.NoError(t, err)
	batch5 := db.NewBatch(DefaultBatchOptions)
	ttl3, err := batch5.TTL([]byte("key3"))
	assert.NoError(t, err)
	assert.Equal(t, time.Duration(-1), ttl3)
	_ = batch5.Rollback()

	// Test TTL key with expiration in database
	err = db.PutWithTTL([]byte("key4"), []byte("value4"), time.Second*20)
	assert.NoError(t, err)
	batch6 := db.NewBatch(DefaultBatchOptions)
	ttl4, err := batch6.TTL([]byte("key4"))
	assert.NoError(t, err)
	assert.True(t, ttl4 > 0 && ttl4 <= time.Second*20)
	_ = batch6.Rollback()

	// Test TTL deleted key in pendingWrites
	// Note: current implementation returns -1, nil for deleted key because
	// it checks Expire == 0 before checking Type == LogRecordDeleted
	batch7 := db.NewBatch(DefaultBatchOptions)
	err = batch7.Put([]byte("key5"), []byte("value5"))
	assert.NoError(t, err)
	err = batch7.Delete([]byte("key5"))
	assert.NoError(t, err)
	ttl5, err := batch7.TTL([]byte("key5"))
	assert.NoError(t, err)
	assert.Equal(t, time.Duration(-1), ttl5)
	_ = batch7.Rollback()
}

func TestBatch_Persist(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// Test empty key
	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Persist(nil)
	assert.Equal(t, ErrKeyIsEmpty, err)
	_ = batch.Rollback()

	// Test read-only batch
	readOnlyBatch := db.NewBatch(BatchOptions{ReadOnly: true})
	err = readOnlyBatch.Persist([]byte("key"))
	assert.Equal(t, ErrReadOnlyBatch, err)
	_ = readOnlyBatch.Rollback()

	// Test persist key not found
	batch2 := db.NewBatch(DefaultBatchOptions)
	err = batch2.Persist([]byte("not-exist"))
	assert.Equal(t, ErrKeyNotFound, err)
	_ = batch2.Rollback()

	// Test persist key with TTL in pendingWrites
	batch3 := db.NewBatch(DefaultBatchOptions)
	err = batch3.PutWithTTL([]byte("key1"), []byte("value1"), time.Second*10)
	assert.NoError(t, err)
	ttl, err := batch3.TTL([]byte("key1"))
	assert.NoError(t, err)
	assert.True(t, ttl > 0)
	err = batch3.Persist([]byte("key1"))
	assert.NoError(t, err)
	ttl2, err := batch3.TTL([]byte("key1"))
	assert.NoError(t, err)
	assert.Equal(t, time.Duration(-1), ttl2)
	_ = batch3.Commit()

	// Test persist key with TTL in database
	err = db.PutWithTTL([]byte("key2"), []byte("value2"), time.Second*10)
	assert.NoError(t, err)
	batch4 := db.NewBatch(DefaultBatchOptions)
	err = batch4.Persist([]byte("key2"))
	assert.NoError(t, err)
	_ = batch4.Commit()
	ttl3, err := db.TTL([]byte("key2"))
	assert.NoError(t, err)
	assert.Equal(t, time.Duration(-1), ttl3)

	// Test persist key without TTL in database (should return directly)
	err = db.Put([]byte("key3"), []byte("value3"))
	assert.NoError(t, err)
	batch5 := db.NewBatch(DefaultBatchOptions)
	err = batch5.Persist([]byte("key3"))
	assert.NoError(t, err)
	_ = batch5.Commit()

	// Test persist deleted key in pendingWrites
	batch6 := db.NewBatch(DefaultBatchOptions)
	err = batch6.PutWithTTL([]byte("key4"), []byte("value4"), time.Second*10)
	assert.NoError(t, err)
	err = batch6.Delete([]byte("key4"))
	assert.NoError(t, err)
	err = batch6.Persist([]byte("key4"))
	assert.Equal(t, ErrKeyNotFound, err)
	_ = batch6.Rollback()
}

func TestBatch_Commit_SyncOption(t *testing.T) {
	testCases := []struct {
		name      string
		dbSync    bool
		batchSync bool
	}{
		{
			name:      "dbSync=false, batchSync=false",
			dbSync:    false,
			batchSync: false,
		},
		{
			name:      "dbSync=false, batchSync=true",
			dbSync:    false,
			batchSync: true,
		},
		{
			name:      "dbSync=true, batchSync=false",
			dbSync:    true,
			batchSync: false,
		},
		{
			name:      "dbSync=true, batchSync=true",
			dbSync:    true,
			batchSync: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			opts := DefaultOptions
			opts.Sync = tc.dbSync
			db, err := Open(opts)
			assert.NoError(t, err)
			defer destroyDB(db)

			// Single operation (uses batch with batchSync=false internally)
			err = db.Put([]byte("key-single"), []byte("val-single"))
			assert.NoError(t, err)

			val, err := db.Get([]byte("key-single"))
			assert.NoError(t, err)
			assert.Equal(t, []byte("val-single"), val)

			// Batch operation with explicit Sync setting
			batch := db.NewBatch(BatchOptions{Sync: tc.batchSync})
			err = batch.Put([]byte("key-batch-1"), []byte("val-1"))
			assert.NoError(t, err)
			err = batch.Put([]byte("key-batch-2"), []byte("val-2"))
			assert.NoError(t, err)
			err = batch.Commit()
			assert.NoError(t, err)

			// Reopen database and verify persisted data
			dir := db.options.DirPath
			err = db.Close()
			assert.NoError(t, err)

			opts2 := DefaultOptions
			opts2.DirPath = dir
			opts2.Sync = tc.dbSync
			db2, err := Open(opts2)
			assert.NoError(t, err)
			defer destroyDB(db2)

			valSingle, err := db2.Get([]byte("key-single"))
			assert.NoError(t, err)
			assert.Equal(t, []byte("val-single"), valSingle)

			valB1, err := db2.Get([]byte("key-batch-1"))
			assert.NoError(t, err)
			assert.Equal(t, []byte("val-1"), valB1)

			valB2, err := db2.Get([]byte("key-batch-2"))
			assert.NoError(t, err)
			assert.Equal(t, []byte("val-2"), valB2)
		})
	}
}

func TestBatch_DoubleCommit(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put(utils.GetTestKey(12), utils.RandomValue(128))
	require.NoError(t, err)
	val1, err := batch.Get(utils.GetTestKey(12))
	require.NoError(t, err)
	assert.NotNil(t, val1)

	err = batch.Commit()
	require.NoError(t, err)

	err = batch.Commit()
	require.ErrorIs(t, err, ErrBatchCommitted)
}

func TestBatch_CommitAndRollback(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put(utils.GetTestKey(12), utils.RandomValue(128))
	require.NoError(t, err)
	val1, err := batch.Get(utils.GetTestKey(12))
	require.NoError(t, err)
	assert.NotNil(t, val1)

	err = batch.Commit()
	require.NoError(t, err)
	err = batch.Rollback()
	require.ErrorIs(t, err, ErrBatchCommitted)
}

func TestBatch_CommitWithErrorAndCommit(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put(utils.GetTestKey(12), utils.RandomValue(128))
	require.NoError(t, err)
	val1, err := batch.Get(utils.GetTestKey(12))
	require.NoError(t, err)
	assert.NotNil(t, val1)

	err = batch.db.dataFiles.Close()
	require.NoError(t, err)

	err = batch.Commit()
	require.ErrorIs(t, err, wal.ErrClosed)
	err = batch.Commit()
	require.ErrorIs(t, err, wal.ErrClosed)
}

func TestBatch_CommitWithErrorAndRollback(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put(utils.GetTestKey(12), utils.RandomValue(128))
	require.NoError(t, err)
	val1, err := batch.Get(utils.GetTestKey(12))
	require.NoError(t, err)
	assert.NotNil(t, val1)

	err = batch.db.dataFiles.Close()
	require.NoError(t, err)

	err = batch.Commit()
	require.ErrorIs(t, err, wal.ErrClosed)
	err = batch.Rollback()
	require.NoError(t, err)
}

func TestBatch_RollbackAndCommit(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put(utils.GetTestKey(12), utils.RandomValue(128))
	require.NoError(t, err)
	val1, err := batch.Get(utils.GetTestKey(12))
	require.NoError(t, err)
	assert.NotNil(t, val1)

	err = batch.Rollback()
	require.NoError(t, err)

	err = batch.Commit()
	require.NoError(t, err)
}

func TestBatch_DoubleRollback(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put(utils.GetTestKey(12), utils.RandomValue(128))
	require.NoError(t, err)
	val1, err := batch.Get(utils.GetTestKey(12))
	require.NoError(t, err)
	assert.NotNil(t, val1)

	err = batch.Rollback()
	require.NoError(t, err)

	err = batch.Rollback()
	require.ErrorIs(t, err, ErrBatchRollbacked)
}

func TestBatch_MultipleCommitConcurrently(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put(utils.GetTestKey(12), utils.RandomValue(128))
	require.NoError(t, err)
	val1, err := batch.Get(utils.GetTestKey(12))
	require.NoError(t, err)
	assert.NotNil(t, val1)

	wg := sync.WaitGroup{}
	wg.Add(10)
	errCh := make(chan error, 10)
	for i := 0; i < 10; i++ {
		go func() {
			defer wg.Done()
			errCh <- batch.Commit()
		}()
	}

	wg.Wait()
	close(errCh)
	errs := make([]error, 0, 10)
	for err = range errCh {
		errs = append(errs, err)
	}
	nilErrCount := 0
	errBatchCommittedCount := 0
	for _, err = range errs {
		if err == nil {
			nilErrCount++
		} else if errors.Is(err, ErrBatchCommitted) {
			errBatchCommittedCount++
		}
	}
	assert.Equal(t, 1, nilErrCount)
	assert.Equal(t, 9, errBatchCommittedCount)
}

func TestBatch_MultipleRollbackConcurrently(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put(utils.GetTestKey(12), utils.RandomValue(128))
	require.NoError(t, err)
	val1, err := batch.Get(utils.GetTestKey(12))
	require.NoError(t, err)
	assert.NotNil(t, val1)

	wg := sync.WaitGroup{}
	wg.Add(10)
	errCh := make(chan error, 10)
	for i := 0; i < 10; i++ {
		go func() {
			defer wg.Done()
			errCh <- batch.Rollback()
		}()
	}

	wg.Wait()
	close(errCh)
	errs := make([]error, 0, 10)
	for err = range errCh {
		errs = append(errs, err)
	}
	nilErrCount := 0
	errBatchRollbackedCount := 0
	for _, err = range errs {
		if err == nil {
			nilErrCount++
		} else if errors.Is(err, ErrBatchRollbacked) {
			errBatchRollbackedCount++
		}
	}
	assert.Equal(t, 1, nilErrCount)
	assert.Equal(t, 9, errBatchRollbackedCount)
}

func TestBatch_DeferRollback_DoesNotReleaseOtherLock(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	g1Committed := make(chan struct{})
	g2Locked := make(chan struct{})
	g1Rollbacked := make(chan struct{})
	g3Acquired := make(chan struct{})
	g3Done := make(chan struct{})

	var g1PutErr, g1CommitErr, g1RollbackErr error

	go func() {
		batch1 := db.NewBatch(DefaultBatchOptions)
		defer func() {
			g1RollbackErr = batch1.Rollback()
			close(g1Rollbacked)
		}()
		g1PutErr = batch1.Put(utils.GetTestKey(1), utils.RandomValue(128))
		g1CommitErr = batch1.Commit()
		close(g1Committed)
		// Hold off deferred Rollback until G2 acquires the write lock.
		<-g2Locked
	}()
	<-g1Committed
	batch2 := db.NewBatch(DefaultBatchOptions)
	close(g2Locked)
	<-g1Rollbacked
	require.NoError(t, g1PutErr)
	require.NoError(t, g1CommitErr)
	require.ErrorIs(t, g1RollbackErr, ErrBatchCommitted)
	// G3 must stay blocked while batch2 holds the write lock; G1's deferred
	// Rollback must not release G2's lock.
	var g3PutErr, g3CommitErr error
	go func() {
		batch3 := db.NewBatch(DefaultBatchOptions)
		close(g3Acquired)
		g3PutErr = batch3.Put(utils.GetTestKey(3), utils.RandomValue(128))
		g3CommitErr = batch3.Commit()
		close(g3Done)
	}()
	select {
	case <-g3Acquired:
		t.Error("goroutine 3 acquired write lock while goroutine 2 still held it")
	case <-time.After(50 * time.Millisecond):
	}
	err = batch2.Put(utils.GetTestKey(2), utils.RandomValue(128))
	require.NoError(t, err)
	err = batch2.Commit()
	require.NoError(t, err)
	<-g3Done
	require.NoError(t, g3PutErr)
	require.NoError(t, g3CommitErr)
	for i := 1; i <= 3; i++ {
		val, err := db.Get(utils.GetTestKey(i))
		require.NoError(t, err)
		require.NotNil(t, val)
	}
}

func TestBatch_ReadOnly_DeferRollback_DoesNotReleaseOtherRLock(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	key := utils.GetTestKey(1)
	val := utils.RandomValue(128)
	err = db.Put(key, val)
	require.NoError(t, err)

	ro1Committed := make(chan struct{})
	ro2Locked := make(chan struct{})
	ro1Rollbacked := make(chan struct{})
	writerAcquired := make(chan struct{})
	writerDone := make(chan struct{})

	var ro1Val []byte
	var ro1GetErr, ro1CommitErr, ro1RollbackErr error
	go func() {
		roBatch1 := db.NewBatch(BatchOptions{ReadOnly: true})
		defer func() {
			ro1RollbackErr = roBatch1.Rollback()
			close(ro1Rollbacked)
		}()

		ro1Val, ro1GetErr = roBatch1.Get(key)
		ro1CommitErr = roBatch1.Commit()
		close(ro1Committed)

		// Hold off deferred Rollback until roBatch2 also holds RLock.
		<-ro2Locked
	}()

	<-ro1Committed
	roBatch2 := db.NewBatch(BatchOptions{ReadOnly: true})
	close(ro2Locked)

	<-ro1Rollbacked
	require.NoError(t, ro1GetErr)
	require.Equal(t, val, ro1Val)
	require.NoError(t, ro1CommitErr)
	require.NoError(t, ro1RollbackErr)

	// Writer must stay blocked while roBatch2 still holds RLock; roBatch1's
	// deferred Rollback must not call RUnlock a second time.
	var writerPutErr, writerCommitErr error
	go func() {
		wBatch := db.NewBatch(DefaultBatchOptions)
		close(writerAcquired)
		writerPutErr = wBatch.Put(utils.GetTestKey(2), utils.RandomValue(128))
		writerCommitErr = wBatch.Commit()
		close(writerDone)
	}()

	select {
	case <-writerAcquired:
		t.Error("writer acquired write lock while roBatch2 still held read lock")
	case <-time.After(50 * time.Millisecond):
	}

	ro2Val, err := roBatch2.Get(key)
	require.NoError(t, err)
	require.Equal(t, val, ro2Val)
	require.NoError(t, roBatch2.Commit())
	require.NoError(t, roBatch2.Rollback())

	<-writerDone
	require.NoError(t, writerPutErr)
	require.NoError(t, writerCommitErr)

	got, err := db.Get(utils.GetTestKey(2))
	require.NoError(t, err)
	require.NotNil(t, got)
}
