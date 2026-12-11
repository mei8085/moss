//  Copyright 2016-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package moss

import (
	"fmt"
	"io/ioutil"
	"os"
	"path"
	"sort"
	"sync"
	"testing"
	"time"
)

// faultFile is a File implementation that can inject write/sync failures,
// simulating a persistently failing storage layer.  While a fault is
// enabled every WriteAt and Sync fails, which deterministically exercises
// the caller's retry-throttling and rollback logic.
type faultFile struct {
	*os.File

	m       sync.Mutex
	enabled bool
}

func (f *faultFile) setFaultEnabled(enabled bool) {
	f.m.Lock()
	f.enabled = enabled
	f.m.Unlock()
}

func (f *faultFile) WriteAt(p []byte, off int64) (int, error) {
	f.m.Lock()
	enabled := f.enabled
	f.m.Unlock()

	if enabled {
		return 0, fmt.Errorf("injected I/O error")
	}

	return f.File.WriteAt(p, off)
}

func (f *faultFile) Sync() error {
	f.m.Lock()
	enabled := f.enabled
	f.m.Unlock()

	if enabled {
		return fmt.Errorf("injected sync error")
	}

	return f.File.Sync()
}

func (f *faultFile) OsFile() *os.File { return f.File }

// faultController creates faultFile's and lets tests flip the fault on/off.
type faultController struct {
	m     sync.Mutex
	files []*faultFile
}

func (fc *faultController) open(name string, flag int, perm os.FileMode) (File, error) {
	f, err := os.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}

	ff := &faultFile{File: f}

	fc.m.Lock()
	fc.files = append(fc.files, ff)
	fc.m.Unlock()

	return ff, nil
}

func (fc *faultController) setFault(enabled bool) {
	fc.m.Lock()
	files := append([]*faultFile{}, fc.files...)
	fc.m.Unlock()

	for _, ff := range files {
		ff.setFaultEnabled(enabled)
	}
}

func findStoreFile(t *testing.T, dir string) string {
	infos, err := ioutil.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir err: %v", err)
	}

	var fnames []string
	for _, fi := range infos {
		if !fi.IsDir() {
			fnames = append(fnames, fi.Name())
		}
	}
	sort.Strings(fnames)

	if len(fnames) == 0 {
		t.Fatalf("expected at least one store file in: %s", dir)
	}

	return path.Join(dir, fnames[len(fnames)-1])
}

func waitForFirstPersisterError(t *testing.T, ch chan struct{}) {
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for first persister error")
	}
}

// TestPersisterFaultThrottleAndGrowth verifies that while persistence is
// failing:
//   - attempts are rate-limited to <= 20/sec,
//   - process CPU usage stays <= 0.2s/sec,
//   - the data file does not grow beyond the space needed for one batch,
//   - every failure still notifies the caller via OnError,
//   - once the fault clears, pending data is persisted within 5 seconds and
//     all accepted keys are readable after reopening the store.
func TestPersisterFaultThrottleAndGrowth(t *testing.T) {
	tmpDir, err := ioutil.TempDir("", "mossFault")
	if err != nil {
		t.Fatalf("tempdir err: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	fc := &faultController{}

	var onErrorCount int64
	var sizeMu sync.Mutex
	recordedSizes := []int64{}
	var errChOnce sync.Once
	errCh := make(chan struct{}, 1)
	var storePath string

	co := CollectionOptions{
		Log: func(format string, a ...interface{}) {},
		OnError: func(e error) {
			onErrorCount++

			sizeMu.Lock()
			if storePath != "" {
				if fi, err := os.Stat(storePath); err == nil {
					recordedSizes = append(recordedSizes, fi.Size())
				}
			}
			sizeMu.Unlock()

			errChOnce.Do(func() { errCh <- struct{}{} })
		},
	}

	store, coll, err := OpenStoreCollection(tmpDir,
		StoreOptions{CollectionOptions: co, OpenFile: fc.open},
		StorePersistOptions{CompactionConcern: CompactionDisable})
	if err != nil || store == nil || coll == nil {
		t.Fatalf("OpenStoreCollection err: %v", err)
	}

	// Write an initial batch so a data file exists and is reused (the
	// append-to-existing-file case is where the runaway growth happened).
	b0, err := coll.NewBatch(100, 100*20)
	if err != nil {
		t.Fatalf("NewBatch err: %v", err)
	}
	for i := 0; i < 100; i++ {
		b0.Set([]byte(fmt.Sprintf("init%05d", i)), []byte("initial-value"))
	}
	if err = coll.ExecuteBatch(b0, WriteOptions{}); err != nil {
		t.Fatalf("ExecuteBatch err: %v", err)
	}
	waitForPersistence(coll)

	storePath = findStoreFile(t, tmpDir)
	fi, err := os.Stat(storePath)
	if err != nil {
		t.Fatalf("stat err: %v", err)
	}
	sizeBefore := fi.Size()

	// Now make persistence fail repeatedly and write 4000 keys.
	fc.setFault(true)

	const numKeys = 4000
	keys := make([]string, 0, numKeys)
	vals := make([]string, 0, numKeys)

	keysPerBatch := 100
	var maxBatchBytes int64
	for base := 0; base < numKeys; base += keysPerBatch {
		b, err := coll.NewBatch(keysPerBatch, keysPerBatch*40)
		if err != nil {
			t.Fatalf("NewBatch err: %v", err)
		}
		var batchBytes int64
		for i := base; i < base+keysPerBatch && i < numKeys; i++ {
			k := fmt.Sprintf("key%05d", i)
			v := fmt.Sprintf("val%05d-abcdefghij", i)
			b.Set([]byte(k), []byte(v))
			keys = append(keys, k)
			vals = append(vals, v)
			batchBytes += int64(len(k) + len(v) + 16)
		}
		if batchBytes > maxBatchBytes {
			maxBatchBytes = batchBytes
		}
		if err = coll.ExecuteBatch(b, WriteOptions{}); err != nil {
			t.Fatalf("ExecuteBatch err: %v", err)
		}
	}

	waitForFirstPersisterError(t, errCh)

	statsA, err := coll.Stats()
	if err != nil {
		t.Fatalf("stats err: %v", err)
	}

	cpu0 := processCPU()
	time0 := time.Now()

	window := 2 * time.Second
	time.Sleep(window)

	cpu1 := processCPU()
	elapsed := time.Since(time0)

	statsB, err := coll.Stats()
	if err != nil {
		t.Fatalf("stats err: %v", err)
	}

	attempts := statsB.TotPersisterLowerLevelUpdateBeg -
		statsA.TotPersisterLowerLevelUpdateBeg
	errs := statsB.TotPersisterLowerLevelUpdateErr -
		statsA.TotPersisterLowerLevelUpdateErr

	attemptsPerSec := float64(attempts) / elapsed.Seconds()
	cpuPerSec := (cpu1 - cpu0).Seconds() / elapsed.Seconds()

	if attempts < 1 || errs < 1 {
		t.Fatalf("expected persistence retries while faulted, attempts: %d, errs: %d",
			attempts, errs)
	}
	if attemptsPerSec > 20.0 {
		t.Errorf("persistence attempts per second too high: %.1f (max 20)",
			attemptsPerSec)
	}
	if cpuPerSec > 0.2 {
		t.Errorf("CPU seconds per second too high: %.3f (max 0.2)", cpuPerSec)
	}

	// Every recorded post-rollback file size must stay within the space
	// needed for the current pending batch, plus a small page-alignment
	// allowance.  This catches the runaway growth (hundreds of MiB)
	// caused by repeatedly appending partial writes to the same file.
	sizeMu.Lock()
	recorded := append([]int64{}, recordedSizes...)
	sizeMu.Unlock()

	if len(recorded) == 0 {
		t.Errorf("expected file size samples from OnError")
	}
	allowance := maxBatchBytes + 8*int64(StorePageSize)
	for _, sz := range recorded {
		if sz-sizeBefore > allowance {
			t.Errorf("file grew beyond one batch: size %d, before %d, allowance %d",
				sz, sizeBefore, allowance)
			break
		}
	}

	// Clear the fault; persistence should recover well within 5 seconds.
	recoveryStart := time.Now()
	fc.setFault(false)
	waitForPersistence(coll)
	recoveryTime := time.Since(recoveryStart)
	if recoveryTime > 5*time.Second {
		t.Errorf("recovery took too long: %v (max 5s)", recoveryTime)
	}

	// Every failure must have notified the caller.  With the fault cleared
	// there are no more in-flight errors, so the counts should agree.
	finalStats, err := coll.Stats()
	if err != nil {
		t.Fatalf("stats err: %v", err)
	}
	if got := uint64(onErrorCount); got != finalStats.TotPersisterLowerLevelUpdateErr {
		t.Errorf("OnError count %d != persistence error count %d",
			got, finalStats.TotPersisterLowerLevelUpdateErr)
	}

	if err = coll.Close(); err != nil {
		t.Errorf("close coll err: %v", err)
	}
	if err = store.Close(); err != nil {
		t.Errorf("close store err: %v", err)
	}

	// Reopen and verify all accepted keys are readable.
	store2, coll2, err := OpenStoreCollection(tmpDir,
		StoreOptions{}, StorePersistOptions{})
	if err != nil || store2 == nil || coll2 == nil {
		t.Fatalf("reopen err: %v", err)
	}
	defer store2.Close()

	ss, err := coll2.Snapshot()
	if err != nil || ss == nil {
		t.Fatalf("snapshot err: %v", err)
	}
	defer ss.Close()

	for i := 0; i < numKeys; i++ {
		v, err := ss.Get([]byte(keys[i]), ReadOptions{})
		if err != nil {
			t.Fatalf("get %s err: %v", keys[i], err)
		}
		if string(v) != vals[i] {
			t.Fatalf("get %s: expected %q, got %q", keys[i], vals[i], v)
		}
	}
}

// TestPersisterFaultClose verifies that Close() returns promptly (within
// 1 second) even while persistence is persistently failing.
func TestPersisterFaultClose(t *testing.T) {
	tmpDir, err := ioutil.TempDir("", "mossFaultClose")
	if err != nil {
		t.Fatalf("tempdir err: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	fc := &faultController{}
	errChOnce := sync.Once{}
	errCh := make(chan struct{}, 1)

	co := CollectionOptions{
		Log: func(format string, a ...interface{}) {},
		OnError: func(e error) {
			errChOnce.Do(func() { errCh <- struct{}{} })
		},
	}

	store, coll, err := OpenStoreCollection(tmpDir,
		StoreOptions{CollectionOptions: co, OpenFile: fc.open},
		StorePersistOptions{CompactionConcern: CompactionDisable})
	if err != nil || store == nil || coll == nil {
		t.Fatalf("OpenStoreCollection err: %v", err)
	}

	b, err := coll.NewBatch(10, 10*20)
	if err != nil {
		t.Fatalf("NewBatch err: %v", err)
	}
	for i := 0; i < 50; i++ {
		b.Set([]byte(fmt.Sprintf("key%05d", i)), []byte("value"))
	}
	if err = coll.ExecuteBatch(b, WriteOptions{}); err != nil {
		t.Fatalf("ExecuteBatch err: %v", err)
	}

	waitForPersistence(coll)

	fc.setFault(true)

	b2, err := coll.NewBatch(50, 50*20)
	if err != nil {
		t.Fatalf("NewBatch err: %v", err)
	}
	for i := 0; i < 50; i++ {
		b2.Set([]byte(fmt.Sprintf("more%05d", i)), []byte("value"))
	}
	if err = coll.ExecuteBatch(b2, WriteOptions{}); err != nil {
		t.Fatalf("ExecuteBatch err: %v", err)
	}

	waitForFirstPersisterError(t, errCh)

	closeStart := time.Now()
	err = coll.Close()
	closeElapsed := time.Since(closeStart)
	if err != nil {
		t.Errorf("close coll err: %v", err)
	}
	if closeElapsed > time.Second {
		t.Errorf("Close took too long with persistent fault: %v (max 1s)",
			closeElapsed)
	}

	store.Close()
}
