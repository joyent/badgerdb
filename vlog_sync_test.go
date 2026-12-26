/*
 * SPDX-FileCopyrightText: © Hypermode Inc. <hello@hypermode.com>
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"errors"
	"fmt"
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
