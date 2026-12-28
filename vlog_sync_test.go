/*
 * SPDX-FileCopyrightText: © Hypermode Inc. <hello@hypermode.com>
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// The value log is synced in the background as it grows, also while files fill up and when the DB closes.
func TestValueLogIsSyncedInTheBackground(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(getTestOptions(dir).WithValueThreshold(1 << 10).WithValueLogFileSize(8 << 20).WithSyncWrites(false))
	require.NoError(t, err)
	value := make([]byte, 1<<20)
	for i := range 40 { // Five files.
		require.NoError(t, db.Update(func(txn *Txn) error { return txn.Set([]byte(fmt.Sprintf("key%02d", i)), value) }))
		require.Less(t, db.vlog.unsynced, int64(len(value)+vlogSyncEvery)*2, "nothing is syncing it")
		db.vlog.behindWG.Wait()
	}
	require.NoError(t, db.Close())

	db, err = Open(getTestOptions(dir))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	require.NoError(t, db.View(func(txn *Txn) error {
		for i := range 40 {
			item, err := txn.Get([]byte(fmt.Sprintf("key%02d", i)))
			require.NoError(t, err)
			require.NoError(t, item.Value(func(v []byte) error {
				require.Len(t, v, len(value))
				return nil
			}))
		}
		return nil
	}))
}

// The kernel reports a failed write once. If the background sync gets it, writes have to fail from then on, as they
// would have if the sync of a full file had got it.
func TestWritesFailAfterAFailedBackgroundSync(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(getTestOptions(dir))
	require.NoError(t, err)
	set := func() error {
		return db.Update(func(txn *Txn) error { return txn.Set([]byte("key"), []byte("value")) })
	}
	require.NoError(t, set())
	broken := errors.New("input/output error")
	db.vlog.syncErr.Store(&broken)
	for range 2 {
		require.ErrorIs(t, set(), broken)
		// A memtable's flush relies on this one before it deletes the WAL.
		require.ErrorIs(t, db.Sync(), broken)
	}
	// Closing doesn't wait for a flush that can't succeed, and loses nothing.
	_ = db.Close()
	db, err = Open(getTestOptions(dir))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	require.NoError(t, db.View(func(txn *Txn) error {
		_, err := txn.Get([]byte("key"))
		return err
	}))
}

// OnValueLogSync hears of every sync of the value log, and of its end.
func TestOnValueLogSync(t *testing.T) {
	var started, ended atomic.Int64
	opt := getTestOptions("").WithValueThreshold(32).WithValueLogFileSize(16 << 20).
		WithOnValueLogSync(func() func() {
			started.Add(1)
			return func() { ended.Add(1) }
		})
	runBadgerTest(t, &opt, func(t *testing.T, db *DB) {
		before := started.Load()
		require.NoError(t, db.vlog.sync())
		require.Equal(t, before+1, started.Load())
		require.Equal(t, started.Load(), ended.Load())

		value := make([]byte, 1<<20)
		for i := range 2 * vlogSyncEvery >> 20 {
			txnSet(t, db, []byte(fmt.Sprintf("key%d", i)), value, 0)
		}
		db.vlog.behindWG.Wait()
		require.Greater(t, started.Load(), before+1, "the background syncs aren't reported")

		// A full file's.
		syncs, files := started.Load(), db.vlog.maxFid
		for i := 0; db.vlog.maxFid == files; i++ {
			txnSet(t, db, []byte(fmt.Sprintf("more%d", i)), value, 0)
		}
		db.vlog.behindWG.Wait()
		require.Greater(t, started.Load(), syncs)
		require.Equal(t, started.Load(), ended.Load())
	})
}
