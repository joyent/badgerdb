/*
 * SPDX-FileCopyrightText: © Hypermode Inc. <hello@hypermode.com>
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

const powerLossWrites = 40

// afterPowerLoss writes key000, key001 and so on, the first half in a memtable that's waiting to be flushed,
// then returns how many of them a copy of the files has after damage. It fails unless those are the
// first ones, each with its value.
func afterPowerLoss(t *testing.T, damage func(dir string)) int {
	t.Helper()
	opt := getTestOptions(t.TempDir()).WithValueThreshold(256)
	db, err := Open(opt)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	value := func(i int) []byte { return bytes.Repeat([]byte{byte('a' + i%26)}, 1000) }
	for i := range powerLossWrites {
		if i == powerLossWrites/2 {
			db.lock.Lock()
			full := db.mt
			db.mt, err = db.newMemTable()
			db.imm = append(db.imm, full)
			db.lock.Unlock()
			require.NoError(t, err)
			defer func() { db.flushChan <- full }()
		}
		require.NoError(t, db.Update(func(txn *Txn) error {
			return txn.Set(fmt.Appendf(nil, "key%03d", i), value(i))
		}))
	}

	opt.Dir, opt.ValueDir = t.TempDir(), ""
	opt.ValueDir = opt.Dir
	files, err := os.ReadDir(db.opt.Dir)
	require.NoError(t, err)
	for _, f := range files {
		data, err := os.ReadFile(filepath.Join(db.opt.Dir, f.Name()))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(opt.Dir, f.Name()), data, 0600))
	}
	damage(opt.Dir)

	survived := 0
	for range 2 { // The second Open has to find the same.
		after, err := Open(opt)
		require.NoError(t, err)
		survived = 0
		require.NoError(t, after.View(func(txn *Txn) error {
			for i := range powerLossWrites {
				item, err := txn.Get(fmt.Appendf(nil, "key%03d", i))
				if errors.Is(err, ErrKeyNotFound) {
					continue
				}
				require.NoError(t, err)
				require.Equal(t, survived, i, "a write is there without one before it")
				survived++
				got, err := item.ValueCopy(nil)
				require.NoError(t, err)
				require.Equal(t, value(i), got, "key%03d", i)
			}
			return nil
		}))
		require.NoError(t, after.Close())
	}
	return survived
}

// zero clears a file from offset on, as if those pages had never been written.
func zero(t *testing.T, name string, offset int) {
	t.Helper()
	data, err := os.ReadFile(name)
	require.NoError(t, err)
	clear(data[offset:])
	require.NoError(t, os.WriteFile(name, data, 0600))
}

func TestPowerLossWithoutDamage(t *testing.T) {
	require.Equal(t, powerLossWrites, afterPowerLoss(t, func(string) {}))
}

// The OS wrote the active memtable's WAL, but not all of the one before it.
func TestPowerLossOfAnOlderWALsEnd(t *testing.T) {
	survived := afterPowerLoss(t, func(dir string) { zero(t, filepath.Join(dir, "00001.mem"), 1000) })
	require.Greater(t, survived, 0)
	require.Less(t, survived, powerLossWrites/2)
}

// Nor any of it.
func TestPowerLossOfAWholeOlderWAL(t *testing.T) {
	require.Zero(t, afterPowerLoss(t, func(dir string) { zero(t, filepath.Join(dir, "00001.mem"), vlogHeaderSize) }))
}

// The OS wrote the WALs, but not all of the values they point to.
func TestPowerLossOfValues(t *testing.T) {
	for _, whole := range []int{powerLossWrites / 4, powerLossWrites * 3 / 4} {
		survived := afterPowerLoss(t, func(dir string) { zero(t, filepath.Join(dir, "000001.vlog"), whole*1040) })
		require.InDelta(t, whole, survived, 2)
	}
}
