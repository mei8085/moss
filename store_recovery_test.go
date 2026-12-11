//  Copyright 2016-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package moss

import (
	"encoding/binary"
	"fmt"
	"io/ioutil"
	"os"
	"path"
	"runtime"
	"testing"
)

// recoveryTestCommit synchronously persists one commit (one batch)
// into the store and returns the file position of the commit's footer.
func recoveryTestCommit(t *testing.T, store *Store, coll Collection,
	commitIdx, numKeys, valBytes int,
	spo StorePersistOptions) (keys map[string]string, footerPos int64) {
	b, err := coll.NewBatch(0, 0)
	if err != nil || b == nil {
		t.Fatalf("expected NewBatch to work, err: %v", err)
	}

	keys = map[string]string{}
	val := make([]byte, valBytes)
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("c%02d-key-%03d", commitIdx, i)
		v := fmt.Sprintf("c%02d-val-%03d-", commitIdx, i)
		copy(val, v)
		keys[k] = string(val)
		b.Set([]byte(k), val)
	}

	if err = coll.ExecuteBatch(b, WriteOptions{}); err != nil {
		t.Fatalf("expected ExecuteBatch to work, err: %v", err)
	}

	ss, err := coll.Snapshot()
	if err != nil || ss == nil {
		t.Fatalf("expected Snapshot to work, err: %v", err)
	}

	llss, err := store.Persist(ss, spo)
	if err != nil || llss == nil {
		t.Fatalf("expected Persist to work, err: %v", err)
	}
	llss.Close()

	store.m.Lock()
	footerPos = store.footer.filePos
	store.m.Unlock()

	return keys, footerPos
}

// recoveryTestFooterInfo returns the file name, file position and
// length of the store's current footer.
func recoveryTestFooterInfo(store *Store) (fileName string, pos, length int64) {
	store.m.Lock()
	defer store.m.Unlock()

	return store.footer.fileName, store.footer.filePos,
		int64(store.footer.Length())
}

// recoveryTestCheckStore verifies that the store contains exactly the
// data of the expected commits: every present key maps to its expected
// value and every absent key is missing.
func recoveryTestCheckStore(t *testing.T, store *Store,
	present []map[string]string, absent []map[string]string) {
	ss, err := store.Snapshot()
	if err != nil || ss == nil {
		t.Fatalf("expected store Snapshot to work, err: %v", err)
	}
	defer ss.Close()

	for _, kvs := range present {
		for k, v := range kvs {
			got, err := ss.Get([]byte(k), ReadOptions{})
			if err != nil || string(got) != v {
				t.Errorf("expected Get(%q) = %q, got: %q, err: %v",
					k, v[:8], got[:minInt(len(got), 8)], err)
			}
		}
	}

	for _, kvs := range absent {
		for k := range kvs {
			got, err := ss.Get([]byte(k), ReadOptions{})
			if err != nil || got != nil {
				t.Errorf("expected Get(%q) to be missing,"+
					" got: %v, err: %v", k, got, err)
			}
		}
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// recoveryTestStoreWithCommits creates a store with 3 commits in a
// single data file, closes it, and returns everything needed to
// corrupt the tail of the file and to verify recovery.
func recoveryTestStoreWithCommits(t *testing.T, tmpDir string) (
	commits []map[string]string, footerPositions []int64,
	fileName string, lastFooterPos, lastFooterLen int64) {
	store, err := OpenStore(tmpDir, StoreOptions{})
	if err != nil || store == nil {
		t.Fatalf("expected open store to work, err: %v", err)
	}

	coll, err := NewCollection(CollectionOptions{})
	if err != nil || coll == nil {
		t.Fatalf("expected NewCollection to work, err: %v", err)
	}
	if err = coll.Start(); err != nil {
		t.Fatalf("expected collection Start to work, err: %v", err)
	}

	// ~40KB per commit, so the 3-commit data file is ~120KB.
	for ci := 0; ci < 3; ci++ {
		keys, footerPos := recoveryTestCommit(t, store, coll,
			ci, 40, 1024, StorePersistOptions{})
		commits = append(commits, keys)
		footerPositions = append(footerPositions, footerPos)
	}

	fileName, lastFooterPos, lastFooterLen = recoveryTestFooterInfo(store)

	if err = coll.Close(); err != nil {
		t.Fatalf("expected collection Close to work, err: %v", err)
	}
	if err = store.Close(); err != nil {
		t.Fatalf("expected store Close to work, err: %v", err)
	}

	return commits, footerPositions, fileName, lastFooterPos, lastFooterLen
}

// recoveryTestReopenAndCheck reopens the store and verifies that it
// recovered to the complete commit at expectedFooterPos, i.e. the data
// of the first two commits is returned and the last (corrupt) commit's
// data is not.
func recoveryTestReopenAndCheck(t *testing.T, tmpDir string,
	commits []map[string]string, expectedFooterPos int64) *Store {
	store2, err := OpenStore(tmpDir, StoreOptions{})
	if err != nil || store2 == nil {
		t.Fatalf("expected reopen to recover previous commit, err: %v", err)
	}

	store2.m.Lock()
	recoveredPos := store2.footer.filePos
	store2.m.Unlock()

	if recoveredPos != expectedFooterPos {
		t.Errorf("expected recovery to footer at pos %d, got: %d",
			expectedFooterPos, recoveredPos)
	}

	recoveryTestCheckStore(t, store2,
		commits[:len(commits)-1], // Data of the complete commits.
		commits[len(commits)-1:]) // Data of the corrupt commit.

	return store2
}

// TestStoreRecoverTornFooter simulates a crash that left only part of
// the last commit's footer (metadata) written at the tail of the data
// file.  Opening the store must recover the previous complete commit
// from the same file.
func TestStoreRecoverTornFooter(t *testing.T) {
	tmpDir, _ := ioutil.TempDir("", "mossStoreRecovery")
	defer os.RemoveAll(tmpDir)

	commits, footerPositions, fileName, lastFooterPos, lastFooterLen :=
		recoveryTestStoreWithCommits(t, tmpDir)

	// Truncate the file into the middle of the last footer, keeping
	// its header (magic, version, length) but dropping the rest.
	f, err := os.OpenFile(path.Join(tmpDir, fileName), os.O_RDWR, 0600)
	if err != nil {
		t.Fatalf("expected open of data file to work, err: %v", err)
	}
	if err = f.Truncate(lastFooterPos + lastFooterLen/2); err != nil {
		t.Fatalf("expected truncate to work, err: %v", err)
	}
	f.Close()

	store2 := recoveryTestReopenAndCheck(t, tmpDir, commits, footerPositions[1])

	if err = store2.Close(); err != nil {
		t.Fatalf("expected store2 Close to work, err: %v", err)
	}
}

// TestStoreRecoverCorruptFooterMeta checks that various corruptions of
// the last commit's footer metadata still allow recovery of the
// previous complete commit from the same data file.
func TestStoreRecoverCorruptFooterMeta(t *testing.T) {
	corruptors := map[string]func(f *os.File, pos, length int64){
		// A huge footer length must not drive a huge allocation.
		"hugeLength": func(f *os.File, pos, length int64) {
			buf := make([]byte, 4)
			binary.LittleEndian.PutUint32(buf, 0xFFFFFFFF)
			f.WriteAt(buf, pos+int64(2*lenMagicBeg)+4)
		},
		// A tiny footer length must not drive a negative allocation.
		"tinyLength": func(f *os.File, pos, length int64) {
			buf := make([]byte, 4)
			binary.LittleEndian.PutUint32(buf, 1)
			f.WriteAt(buf, pos+int64(2*lenMagicBeg)+4)
		},
		// A corrupt version.
		"badVersion": func(f *os.File, pos, length int64) {
			buf := make([]byte, 4)
			binary.LittleEndian.PutUint32(buf, 0xDEADBEEF)
			f.WriteAt(buf, pos+int64(2*lenMagicBeg))
		},
		// Garbage in the middle of the JSON metadata.
		"corruptJSON": func(f *os.File, pos, length int64) {
			buf := make([]byte, 16)
			for i := range buf {
				buf[i] = 0xFF
			}
			f.WriteAt(buf, pos+int64(footerBegLen)+10)
		},
		// A corrupt footer offset in the footer trailer.
		"badOffset": func(f *os.File, pos, length int64) {
			buf := make([]byte, 8)
			binary.LittleEndian.PutUint64(buf, 0x0123456789ABCDEF)
			f.WriteAt(buf, pos+length-int64(footerEndLen))
		},
	}

	for label, corruptor := range corruptors {
		t.Run(label, func(t *testing.T) {
			tmpDir, _ := ioutil.TempDir("", "mossStoreRecovery")
			defer os.RemoveAll(tmpDir)

			commits, footerPositions, fileName, lastFooterPos, lastFooterLen :=
				recoveryTestStoreWithCommits(t, tmpDir)

			f, err := os.OpenFile(path.Join(tmpDir, fileName),
				os.O_RDWR, 0600)
			if err != nil {
				t.Fatalf("expected open of data file to work, err: %v", err)
			}
			corruptor(f, lastFooterPos, lastFooterLen)
			f.Sync()
			f.Close()

			var ms0, ms1 runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&ms0)

			store2 := recoveryTestReopenAndCheck(t, tmpDir,
				commits, footerPositions[1])

			runtime.ReadMemStats(&ms1)

			// Recovery of this ~120KB database with a corrupt tail
			// must not allocate excessively; the corrupt footer length
			// (e.g. 4GB) must not drive the allocation.
			if ms1.TotalAlloc-ms0.TotalAlloc > 200<<20 {
				t.Errorf("expected recovery to allocate < 200MB,"+
					" allocated: %d bytes", ms1.TotalAlloc-ms0.TotalAlloc)
			}

			if err = store2.Close(); err != nil {
				t.Fatalf("expected store2 Close to work, err: %v", err)
			}
		})
	}
}

// TestStoreRecoverCompactedFile verifies that the recovery semantics
// also hold for a compacted data file: after a full compaction (which
// produces a new data file) and subsequent commits appended to that
// file, a torn last footer still recovers the previous complete commit
// from the compacted file.
func TestStoreRecoverCompactedFile(t *testing.T) {
	tmpDir, _ := ioutil.TempDir("", "mossStoreRecovery")
	defer os.RemoveAll(tmpDir)

	store, err := OpenStore(tmpDir, StoreOptions{})
	if err != nil || store == nil {
		t.Fatalf("expected open store to work, err: %v", err)
	}

	coll, err := NewCollection(CollectionOptions{})
	if err != nil || coll == nil {
		t.Fatalf("expected NewCollection to work, err: %v", err)
	}
	if err = coll.Start(); err != nil {
		t.Fatalf("expected collection Start to work, err: %v", err)
	}

	var commits []map[string]string

	// 3 commits, then a 4th commit that forces a full compaction into
	// a new data file.
	for ci := 0; ci < 4; ci++ {
		spo := StorePersistOptions{}
		if ci == 3 {
			spo.CompactionConcern = CompactionForce
		}
		keys, _ := recoveryTestCommit(t, store, coll, ci, 40, 1024, spo)
		commits = append(commits, keys)
	}

	store.m.Lock()
	compactions := store.totCompactions
	store.m.Unlock()
	if compactions <= 0 {
		t.Fatalf("expected a compaction to have happened")
	}

	compactedFileName, _, _ := recoveryTestFooterInfo(store)

	// 2 more commits, appended to the compacted data file.
	for ci := 4; ci < 6; ci++ {
		keys, _ := recoveryTestCommit(t, store, coll, ci, 40, 1024,
			StorePersistOptions{})
		commits = append(commits, keys)
	}

	fileName, lastFooterPos, lastFooterLen := recoveryTestFooterInfo(store)
	if fileName != compactedFileName {
		t.Fatalf("expected commits to append to the compacted file %q,"+
			" got: %q", compactedFileName, fileName)
	}

	// The footer position of the 5th commit (the complete commit that
	// recovery should fall back to).
	store.m.Lock()
	prevFooterPos := store.footer.PrevFooterOffset
	store.m.Unlock()

	if err = coll.Close(); err != nil {
		t.Fatalf("expected collection Close to work, err: %v", err)
	}
	if err = store.Close(); err != nil {
		t.Fatalf("expected store Close to work, err: %v", err)
	}

	// Tear the last commit's footer: keep its header, drop the rest.
	f, err := os.OpenFile(path.Join(tmpDir, fileName), os.O_RDWR, 0600)
	if err != nil {
		t.Fatalf("expected open of data file to work, err: %v", err)
	}
	if err = f.Truncate(lastFooterPos + lastFooterLen/2); err != nil {
		t.Fatalf("expected truncate to work, err: %v", err)
	}
	f.Close()

	store2, err := OpenStore(tmpDir, StoreOptions{})
	if err != nil || store2 == nil {
		t.Fatalf("expected reopen to recover previous commit, err: %v", err)
	}

	store2.m.Lock()
	recoveredPos := store2.footer.filePos
	recoveredFile := store2.footer.fileName
	store2.m.Unlock()

	if recoveredFile != compactedFileName {
		t.Errorf("expected recovery from compacted file %q, got: %q",
			compactedFileName, recoveredFile)
	}
	if recoveredPos != prevFooterPos {
		t.Errorf("expected recovery to footer at pos %d, got: %d",
			prevFooterPos, recoveredPos)
	}

	// The recovered data must belong to the 5th (last complete)
	// commit: commits 0-4 visible, commit 5 (torn) missing.
	recoveryTestCheckStore(t, store2, commits[:5], commits[5:])

	if err = store2.Close(); err != nil {
		t.Fatalf("expected store2 Close to work, err: %v", err)
	}
}
