/*
 * SPDX-FileCopyrightText: © Hypermode Inc. <hello@hypermode.com>
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/table"
	"github.com/dgraph-io/badger/v4/y"
)

// These tests cover value log GC resurrecting deleted keys: a GC write-back
// re-inserts an old version at the top of the LSM tree, and once a compaction
// purges the newer tombstone (or expired version) beneath it, the key is back.
// They lay the LSM tree out by hand with real writes, flushes and runCompactDef
// calls, so every case is deterministic. See gcWriteBackVerdict.

var gcrKey = []byte("foo")

func gcrOpen(t *testing.T, dir string) *DB {
	opt := DefaultOptions(dir).
		WithNumCompactors(0).
		WithValueThreshold(1 << 10). // 1 KB: the 4 KB value goes to the vlog
		WithCompression(options.None).
		WithCompactL0OnClose(false).
		WithLogger(nil)
	opt.managedTxns = true
	db, err := Open(opt)
	require.NoError(t, err)
	return db
}

func gcrBigVal() []byte { return bytes.Repeat([]byte("x"), 4<<10) }

func gcrSet(t *testing.T, db *DB, key, val []byte, ts uint64, expiresAt uint64) {
	txn := db.NewTransactionAt(ts-1, true)
	e := NewEntry(key, val)
	e.ExpiresAt = expiresAt
	require.NoError(t, txn.SetEntry(e))
	require.NoError(t, txn.CommitAt(ts, nil))
}

func gcrDelete(t *testing.T, db *DB, key []byte, ts uint64) {
	txn := db.NewTransactionAt(ts-1, true)
	require.NoError(t, txn.Delete(key))
	require.NoError(t, txn.CommitAt(ts, nil))
}

// gcrFlush flushes the mutable memtable to an L0 table, as
// TestVlogGCRaceDeletedKeyReappearsReal does.
func gcrFlush(t *testing.T, db *DB) {
	db.lock.Lock()
	oldMt := db.mt
	nmt, err := db.newMemTable()
	require.NoError(t, err)
	db.mt = nmt
	db.lock.Unlock()
	require.NoError(t, db.handleMemTableFlush(oldMt, nil))
	oldMt.DecrRef()
}

// gcrCompact compacts top (all of level from's tables if nil, and nothing if
// there are none) into level to, together with only the tables of level to
// that overlap top, as a picked compaction would.
func gcrCompact(t *testing.T, db *DB, from, to int, top []*table.Table) {
	thisLevel, nextLevel := db.lc.levels[from], db.lc.levels[to]
	if top == nil {
		thisLevel.RLock()
		top = append([]*table.Table{}, thisLevel.tables...)
		thisLevel.RUnlock()
		if len(top) == 0 {
			return
		}
	}
	kr := getKeyRange(top...)
	nextLevel.RLock()
	l, r := nextLevel.overlappingTables(levelHandlerRLocked{}, kr)
	bot := append([]*table.Table{}, nextLevel.tables[l:r]...)
	nextLevel.RUnlock()
	cd := compactDef{
		thisLevel: thisLevel,
		nextLevel: nextLevel,
		top:       top,
		bot:       bot,
		thisRange: kr,
		nextRange: kr,
		t:         db.lc.levelTargets(),
	}
	if len(bot) > 0 {
		cd.nextRange = getKeyRange(bot...)
	}
	require.NoError(t, db.lc.runCompactDef(-1, from, cd))
}

// gcrTableWith returns level's table holding key.
func gcrTableWith(t *testing.T, db *DB, level int, key []byte) *table.Table {
	lh := db.lc.levels[level]
	lh.RLock()
	defer lh.RUnlock()
	for _, tbl := range lh.tables {
		if bytes.Compare(y.ParseKey(tbl.Smallest()), key) <= 0 &&
			bytes.Compare(key, y.ParseKey(tbl.Biggest())) <= 0 {
			return tbl
		}
	}
	require.Failf(t, "no table", "L%d has no table holding %q", level, key)
	return nil
}

// gcrPushToL2 moves whatever the memtable holds (key among it) down to L2
// through L0 and L1, leaving L1's other tables alone.
func gcrPushToL2(t *testing.T, db *DB, key []byte) {
	gcrFlush(t, db)
	gcrCompact(t, db, 0, 1, nil)
	gcrCompact(t, db, 1, 2, []*table.Table{gcrTableWith(t, db, 1, key)})
}

// gcrSetUpL2AndL1 opens a DB whose L2 holds a table [a .. z] with foo@100 (its
// value in the value log) and whose L1 holds one table [b], which overlaps
// that L2 table but not foo. Compacting [b] into L2 is how the tests purge
// foo's versions at L2 without touching the memtable, L0 or the rest of L1.
func gcrSetUpL2AndL1(t *testing.T, extra func(db *DB)) *DB {
	dir := t.TempDir()
	db := gcrOpen(t, dir)
	gcrSet(t, db, []byte("a"), []byte("a"), 100, 0)
	gcrSet(t, db, gcrKey, gcrBigVal(), 100, 0)
	gcrSet(t, db, []byte("z"), []byte("z"), 100, 0)
	if extra != nil {
		extra(db)
	}
	require.NoError(t, db.Close())

	db = gcrOpen(t, dir)
	gcrCompact(t, db, 0, 2, nil)
	gcrSet(t, db, []byte("b"), []byte("b"), 100, 0)
	gcrFlush(t, db)
	gcrCompact(t, db, 0, 1, nil)
	return db
}

// gcrPurgeL2 compacts L1's [b] into L2 with discardTs at 200, which purges
// every version of foo at L2 that is under a tombstone (or expired) version.
func gcrPurgeL2(t *testing.T, db *DB) {
	db.SetDiscardTs(200)
	gcrCompact(t, db, 1, 2, []*table.Table{gcrTableWith(t, db, 1, []byte("b"))})
	l2, err := db.lc.levels[2].get(y.KeyWithTs(gcrKey, math.MaxUint64))
	require.NoError(t, err)
	require.Zero(t, l2.Version, "the compaction must have purged foo from L2")
}

// gcrValueLogFile returns the vlog file holding key@version's value.
func gcrValueLogFile(t *testing.T, db *DB, key []byte, version uint64) *logFile {
	vs, err := db.get(y.KeyWithTs(key, version))
	require.NoError(t, err)
	require.Equal(t, version, vs.Version)
	require.NotZero(t, vs.Meta&bitValuePointer, "%q@%d must be in the value log", key, version)
	var vp valuePointer
	vp.Decode(vs.Value)
	db.vlog.filesLock.RLock()
	defer db.vlog.filesLock.RUnlock()
	require.Less(t, vp.Fid, db.vlog.maxFid, "the value must not be in the active vlog file")
	lf := db.vlog.filesMap[vp.Fid]
	require.NotNil(t, lf)
	return lf
}

func gcrRequireGone(t *testing.T, db *DB, msg string) {
	err := db.View(func(txn *Txn) error {
		_, err := txn.Get(gcrKey)
		return err
	})
	require.Equal(t, ErrKeyNotFound, err, "deleted key came back: %s", msg)
}

// gcrRequireSnapshotValue checks that a reader at readTs, beneath the newer
// version, still reads the old value after its vlog file is gone.
func gcrRequireSnapshotValue(t *testing.T, db *DB, readTs uint64, want []byte) {
	txn := db.NewTransactionAt(readTs, false)
	defer txn.Discard()
	item, err := txn.Get(gcrKey)
	require.NoError(t, err)
	got, err := item.ValueCopy(nil)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// gcrMemtableHasKey reports whether the mutable memtable holds any version of
// gcrKey, i.e. whether GC wrote something back.
func gcrMemtableHasKey(db *DB) bool {
	vs := db.mt.sl.Get(y.KeyWithTs(gcrKey, math.MaxUint64))
	return vs.Meta != 0 || vs.Value != nil
}

// TestVlogGCDeletedBeforeScanStaysDeleted is the case Spartan hits: the key is
// deleted, and the tombstone flushed to L0, before GC scans the file holding
// its value. v4.9.6 writes foo@100 back (its lookup at version 100 can't see
// the tombstone), a last-level compaction then purges the tombstone and
// foo@100, and the write-back is all that is left.
func TestVlogGCDeletedBeforeScanStaysDeleted(t *testing.T) {
	for _, tc := range []struct {
		name string
		// discardTs while GC runs: above the tombstone, no reader can look
		// beneath it and GC skips the entry; below, a reader may, and GC writes
		// it back with a copy of the tombstone.
		gcDiscardTs  uint64
		wantSkipped  bool
		snapshotRead bool
	}{
		{name: "horizon above tombstone", gcDiscardTs: 200, wantSkipped: true},
		{name: "horizon below tombstone", gcDiscardTs: 50, snapshotRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db := gcrOpen(t, dir)
			gcrSet(t, db, []byte("a"), []byte("a"), 100, 0)
			gcrSet(t, db, gcrKey, gcrBigVal(), 100, 0)
			gcrSet(t, db, []byte("z"), []byte("z"), 100, 0)
			require.NoError(t, db.Close())

			db = gcrOpen(t, dir)
			defer func() { require.NoError(t, db.Close()) }()
			gcrCompact(t, db, 0, 2, nil) // a, foo@100, z at L2 (the last non-empty level)

			gcrDelete(t, db, gcrKey, 101)
			gcrFlush(t, db) // tombstone in L0
			db.SetDiscardTs(tc.gcDiscardTs)

			require.NoError(t, db.vlog.rewrite(gcrValueLogFile(t, db, gcrKey, 100)))
			require.Equal(t, !tc.wantSkipped, gcrMemtableHasKey(db),
				"GC must write foo@100 back only if a reader may still see it")
			if tc.snapshotRead {
				gcrRequireSnapshotValue(t, db, 100, gcrBigVal())
			}
			gcrRequireGone(t, db, "after GC")

			// Purge the tombstone and foo@100 at the last level, with any
			// write-back still in the memtable.
			db.SetDiscardTs(200)
			gcrCompact(t, db, 0, 2, nil)
			gcrRequireGone(t, db, "after the tombstone was purged")

			// And move whatever GC wrote back down to the last level too.
			gcrFlush(t, db)
			gcrCompact(t, db, 0, 2, nil)
			gcrRequireGone(t, db, "after the write-back reached the last level")
		})
	}
}

// TestVlogGCRaceWindowStaysDeleted deletes the key between GC's scan and its
// write-back (vlogGCPauseHook), so only the re-check in writeToLSM can see it.
func TestVlogGCRaceWindowStaysDeleted(t *testing.T) {
	// A managed-mode delete at a version below the clamp (120 < MaxVersion 150
	// when GC starts), purged with foo@100 before the write-back lands. The
	// clamp doesn't protect it; the re-check must notice that foo@100 is gone.
	t.Run("purged in the window below the clamp", func(t *testing.T) {
		db := gcrSetUpL2AndL1(t, func(db *DB) {
			gcrSet(t, db, []byte("bar"), []byte("bar"), 150, 0)
		})
		defer func() { require.NoError(t, db.Close()) }()
		db.vlogGCPauseHook = func() {
			db.vlogGCPauseHook = nil
			gcrDelete(t, db, gcrKey, 120)
			db.SetDiscardTs(200)       // only after the commit: managed mode asserts it
			gcrPushToL2(t, db, gcrKey) // tombstone and foo@100 purged
			gcrRequireGone(t, db, "in the window")
		}
		require.NoError(t, db.vlog.rewrite(gcrValueLogFile(t, db, gcrKey, 100)))
		require.False(t, gcrMemtableHasKey(db), "nothing to write back once foo@100 is purged")
		gcrRequireGone(t, db, "after GC")
	})

	// The tombstone is flushed and moved down to L2 during the window, while a
	// reader may still look beneath it, so the write-back needs a shadow. v4.9.6
	// writes foo@100 back alone, and the key is back once the clamp has ended
	// and the tombstone is purged with the write-back still in the memtable.
	t.Run("tombstone moved down in the window", func(t *testing.T) {
		db := gcrSetUpL2AndL1(t, nil)
		defer func() { require.NoError(t, db.Close()) }()
		db.SetDiscardTs(50)
		db.vlogGCPauseHook = func() {
			db.vlogGCPauseHook = nil
			gcrDelete(t, db, gcrKey, 160)
			gcrPushToL2(t, db, gcrKey) // kept: 160 > discardTs
		}
		require.NoError(t, db.vlog.rewrite(gcrValueLogFile(t, db, gcrKey, 100)))
		require.True(t, gcrMemtableHasKey(db), "a reader at 100 still needs foo@100")
		gcrRequireSnapshotValue(t, db, 100, gcrBigVal())
		gcrRequireGone(t, db, "after GC")

		gcrPurgeL2(t, db)
		gcrRequireGone(t, db, "after the tombstone was purged")

		gcrPushToL2(t, db, gcrKey)
		gcrRequireGone(t, db, "after the write-back reached L2")
	})
}

// TestVlogGCCrossLevelStaysDeleted is the layout behind the gap found in
// dgraph-io/badger#2347: the write-back sits in an L1 table (or in L0) that an
// L1→L2 compaction doesn't pick, while that compaction purges the tombstone in
// an L2 table it pulls in through another L1 table. Nothing above L2 is looked
// at, so only a shadow travelling with the write-back keeps the key deleted.
func TestVlogGCCrossLevelStaysDeleted(t *testing.T) {
	for _, tc := range []struct {
		name string
		// inWindow deletes during GC (vlogGCPauseHook) rather than before it.
		inWindow bool
		// ttl makes the newer version an entry with a TTL, live during GC and
		// expired by the purge, instead of a tombstone.
		ttl bool
		// wbLevel is where the write-back sits when the tombstone is purged.
		wbLevel int
	}{
		{name: "delete before scan, write-back in L1", wbLevel: 1},
		{name: "delete before scan, write-back in L0", wbLevel: 0},
		{name: "delete in window, write-back in L1", inWindow: true, wbLevel: 1},
		{name: "delete in window, write-back in L0", inWindow: true, wbLevel: 0},
		{name: "ttl before scan, write-back in L1", ttl: true, wbLevel: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := gcrSetUpL2AndL1(t, nil)
			defer func() { require.NoError(t, db.Close()) }()

			db.SetDiscardTs(50) // a reader may look beneath the newer version
			lf := gcrValueLogFile(t, db, gcrKey, 100)
			var expiresAt uint64
			kill := func() {
				if tc.ttl {
					expiresAt = uint64(time.Now().Add(2 * time.Second).Unix())
					gcrSet(t, db, gcrKey, []byte("short-lived"), 160, expiresAt)
				} else {
					gcrDelete(t, db, gcrKey, 160)
				}
				gcrPushToL2(t, db, gcrKey) // L2's [a .. z] holds foo@160 and foo@100
			}
			if tc.inWindow {
				db.vlogGCPauseHook = func() {
					db.vlogGCPauseHook = nil
					kill()
				}
			} else {
				kill()
			}

			require.NoError(t, db.vlog.rewrite(lf))
			require.True(t, gcrMemtableHasKey(db), "a reader at 100 still needs foo@100")
			gcrRequireSnapshotValue(t, db, 100, gcrBigVal())

			gcrFlush(t, db)
			if tc.wbLevel == 1 {
				gcrCompact(t, db, 0, 1, nil) // L1: [b] [foo], separate tables
				require.Len(t, db.lc.levels[1].tables, 2)
			}

			if tc.ttl {
				for uint64(time.Now().Unix()) <= expiresAt {
					time.Sleep(100 * time.Millisecond)
				}
			}
			gcrRequireGone(t, db, "before the purge")

			// L1→L2 picking only [b]: it pulls in L2's [a .. z] and, with
			// nothing below L2, purges foo@160 and foo@100 there.
			gcrPurgeL2(t, db)
			gcrRequireGone(t, db, "after L2's tombstone was purged")

			// Finally bring the write-back and its shadow down to L2.
			gcrCompact(t, db, 0, 1, nil)
			gcrCompact(t, db, 1, 2, nil)
			gcrRequireGone(t, db, "after the write-back reached L2")
		})
	}
}
