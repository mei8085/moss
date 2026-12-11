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
	"sync"
	"testing"
	"time"
)

// pauseFile wraps a File and lets a test pause a writer precisely when it
// starts writing into a given file, so a read-only open can be interleaved
// at a chosen point of a compaction.
type pauseFile struct {
	File
	once    *sync.Once
	armed   chan struct{} // When nil, the pause is always armed.
	started chan struct{}
	resume  chan struct{}
}

func (f *pauseFile) OsFile() *os.File {
	if of, ok := f.File.(*os.File); ok {
		return of
	}
	return nil
}

func (f *pauseFile) WriteAt(p []byte, off int64) (int, error) {
	if off > 0 {
		armed := true
		if f.armed != nil {
			select {
			case <-f.armed:
			default:
				armed = false
			}
		}
		if armed {
			f.once.Do(func() {
				close(f.started)
				<-f.resume
			})
		}
	}
	return f.File.WriteAt(p, off)
}

// writeSegmentsAndClose opens a store at dir and writes nSegments distinct
// batches, persisting each one, then closes the store.  It returns the
// mirror of expected key/values.
func writeSegmentsAndClose(t *testing.T, dir string, nSegments int,
	opts StoreOptions) map[string]string {
	store, coll, err := OpenStoreCollection(dir, opts,
		StorePersistOptions{CompactionConcern: CompactionDisable})
	if err != nil {
		t.Fatalf("setup open: %v", err)
	}

	mirror := map[string]string{}
	for s := 0; s < nSegments; s++ {
		b, err := coll.NewBatch(0, 0)
		if err != nil {
			t.Fatalf("new batch: %v", err)
		}
		for i := 0; i < 100; i++ {
			k := fmt.Sprintf("seg%02d-key%03d", s, i)
			v := fmt.Sprintf("val-%d-%d", s, i)
			if err := b.Set([]byte(k), []byte(v)); err != nil {
				t.Fatalf("batch set: %v", err)
			}
			mirror[k] = v
		}
		if err := coll.ExecuteBatch(b, WriteOptions{}); err != nil {
			t.Fatalf("exec batch: %v", err)
		}
		b.Close()
		waitForPersistence(coll)
	}

	coll.Close()
	store.Close()

	return mirror
}

// checkSnapshot reads every entry in ss and validates it against mirror,
// returning the number of entries seen.
func checkSnapshot(t *testing.T, ss Snapshot, mirror map[string]string,
	label string) int {
	iter, err := ss.StartIterator(nil, nil, IteratorOptions{})
	if err != nil || iter == nil {
		t.Fatalf("%s: start iterator: %v", label, err)
	}
	defer iter.Close()

	n := 0
	for {
		k, v, err := iter.Current()
		if err == ErrIteratorDone {
			break
		}
		if err != nil {
			t.Fatalf("%s: iter current: %v", label, err)
		}
		if want, ok := mirror[string(k)]; !ok {
			t.Fatalf("%s: unexpected key %q", label, k)
		} else if string(v) != want {
			t.Fatalf("%s: key %q value %q != %q", label, k, v, want)
		}
		n++
		if iter.Next() == ErrIteratorDone {
			break
		}
	}

	return n
}

func dirNames(t *testing.T, dir string) []string {
	infos, err := ioutil.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	names := make([]string, 0, len(infos))
	for _, fi := range infos {
		names = append(names, fi.Name())
	}
	return names
}

func sameNames(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := map[string]int{}
	for _, x := range a {
		seen[x]++
	}
	for _, x := range b {
		seen[x]--
	}
	for _, v := range seen {
		if v != 0 {
			return false
		}
	}
	return true
}

// TestReadOnlyOpenDuringFullCompaction exercises a read-only open interleaved
// with a writer performing a forced (full) compaction into a new file.  The
// read-only opener must see the last complete commit, must not change any file
// on disk, and the writer must retain all data after it closes.
func TestReadOnlyOpenDuringFullCompaction(t *testing.T) {
	dir, _ := ioutil.TempDir("", "mossStore")
	defer os.RemoveAll(dir)

	mirror := writeSegmentsAndClose(t, dir, 2, StoreOptions{})

	started := make(chan struct{})
	resume := make(chan struct{})
	once := &sync.Once{}
	target := FormatFName(2) // Next file a full compaction will create.

	store, err := OpenStore(dir, StoreOptions{
		OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
			f, err := os.OpenFile(name, flag, perm)
			if err != nil {
				return nil, err
			}
			if path.Base(name) == target {
				return &pauseFile{File: f, once: once,
					started: started, resume: resume}, nil
			}
			return f, nil
		},
	})
	if err != nil {
		t.Fatalf("writer open: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, err := store.Persist(nil,
			StorePersistOptions{CompactionConcern: CompactionForce})
		errCh <- err
	}()

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("compaction did not start")
	}

	// The compaction has created the new file but not yet completed it.
	before := dirNames(t, dir)

	ro, err := OpenStore(dir, StoreOptions{
		CollectionOptions: CollectionOptions{ReadOnly: true},
	})
	if err != nil {
		t.Fatalf("read-only open during compaction: %v", err)
	}
	ss, _ := ro.Snapshot()
	if n := checkSnapshot(t, ss, mirror, "read-only-mid-compaction"); n != len(mirror) {
		t.Errorf("read-only saw %d keys, want %d", n, len(mirror))
	}
	ss.Close()
	ro.Close()

	after := dirNames(t, dir)
	if !sameNames(before, after) {
		t.Fatalf("read-only open modified files: before=%v after=%v",
			before, after)
	}

	close(resume)
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("persist err: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("persist hung")
	}
	store.Close()

	// Reopen normally and verify all confirmed data survives.
	store2, coll2, err := OpenStoreCollection(dir, StoreOptions{},
		StorePersistOptions{CompactionConcern: CompactionDisable})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	ss2, _ := coll2.Snapshot()
	if n := checkSnapshot(t, ss2, mirror, "reopen"); n != len(mirror) {
		t.Errorf("after writer close: got %d keys, want %d", n, len(mirror))
	}
	ss2.Close()
	coll2.Close()
	store2.Close()
}

// TestReadOnlyOpenDuringPartialCompaction exercises a read-only open while a
// writer performs a partial compaction that appends into the same file.  At
// this point the file contains a newer, incomplete footer beyond the last
// complete one; the read-only opener must still find the last complete commit
// and leave the files untouched.
func TestReadOnlyOpenDuringPartialCompaction(t *testing.T) {
	dir, _ := ioutil.TempDir("", "mossStore")
	defer os.RemoveAll(dir)

	// A large base segment plus a stream of small incoming segments drives the
	// leveled policy into partial compactions that append into the existing
	// file instead of doing a full compaction into a new file.
	so := StoreOptions{
		CompactionPercentage:       0.99,
		CompactionLevelMaxSegments: 2,
		CompactionLevelMultiplier:  3,
		CompactionBufferPages:      1,
	}

	started := make(chan struct{})
	resume := make(chan struct{})
	once := &sync.Once{}
	armed := make(chan struct{})

	openFile := func(name string, flag int, perm os.FileMode) (File, error) {
		f, err := os.OpenFile(name, flag, perm)
		if err != nil {
			return nil, err
		}
		return &pauseFile{File: f, once: once, armed: armed,
			started: started, resume: resume}, nil
	}

	store, coll, err := OpenStoreCollection(dir, StoreOptions{
		CollectionOptions:          so.CollectionOptions,
		CompactionPercentage:       so.CompactionPercentage,
		CompactionLevelMaxSegments: so.CompactionLevelMaxSegments,
		CompactionLevelMultiplier:  so.CompactionLevelMultiplier,
		CompactionBufferPages:      so.CompactionBufferPages,
		OpenFile:                   openFile,
	}, StorePersistOptions{CompactionConcern: CompactionAllow})
	if err != nil {
		t.Fatalf("setup open: %v", err)
	}

	mirror := map[string]string{}

	exec := func(gen func(b Batch)) {
		b, _ := coll.NewBatch(0, 0)
		gen(b)
		if err := coll.ExecuteBatch(b, WriteOptions{}); err != nil {
			t.Fatalf("exec: %v", err)
		}
		b.Close()
	}

	// Establish the large base segment.
	exec(func(b Batch) {
		for i := 0; i < 5000; i++ {
			k := fmt.Sprintf("big-%05d", i)
			b.Set([]byte(k), []byte(k))
			mirror[k] = k
		}
	})
	waitForPersistence(coll)

	// Add a couple of small segments (no partial compaction yet).
	for s := 0; s < 2; s++ {
		s := s
		exec(func(b Batch) {
			for i := 0; i < 20; i++ {
				k := fmt.Sprintf("small-%02d-%03d", s, i)
				v := fmt.Sprintf("val-%d-%d", s, i)
				b.Set([]byte(k), []byte(v))
				mirror[k] = v
			}
		})
		waitForPersistence(coll)
	}

	// Arm the pause, then add one more small segment.  Per the leveled policy
	// this triggers a partial compaction that appends into the same file, and
	// the persister will block in WriteAt once it starts writing that output.
	//
	// The last complete commit as seen by a concurrent reader is the state
	// before this incoming segment.
	frozen := make(map[string]string, len(mirror))
	for k, v := range mirror {
		frozen[k] = v
	}

	close(armed)

	s := 2
	exec(func(b Batch) {
		for i := 0; i < 20; i++ {
			k := fmt.Sprintf("small-%02d-%03d", s, i)
			v := fmt.Sprintf("val-%d-%d", s, i)
			b.Set([]byte(k), []byte(v))
			mirror[k] = v
		}
	})

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		close(resume)
		coll.Close()
		store.Close()
		t.Fatal("partial compaction did not start")
	}

	// Confirm this really is a same-file append (a partial compaction without
	// a new file).
	if n := len(dirNames(t, dir)); n != 1 {
		t.Fatalf("expected a single file during partial compaction, got %d: %v",
			n, dirNames(t, dir))
	}

	before := dirNames(t, dir)

	ro, err := OpenStore(dir, StoreOptions{
		CollectionOptions: CollectionOptions{ReadOnly: true},
	})
	if err != nil {
		t.Fatalf("read-only open during partial compaction: %v", err)
	}
	ss, _ := ro.Snapshot()
	// The read-only opener sees the last *complete* commit.  The in-progress
	// compaction's data is not yet committed, so the frozen mirror (taken
	// before this incoming segment) is the expected content.
	if n := checkSnapshot(t, ss, frozen, "read-only-partial-compaction"); n != len(frozen) {
		t.Errorf("read-only saw %d keys, want %d", n, len(frozen))
	}
	ss.Close()
	ro.Close()

	after := dirNames(t, dir)
	if !sameNames(before, after) {
		t.Fatalf("read-only open modified files: before=%v after=%v",
			before, after)
	}

	close(resume)
	waitForPersistence(coll)
	coll.Close()
	store.Close()

	// The just-added small segment must now be durable too.
	store2, coll2, err := OpenStoreCollection(dir, StoreOptions{},
		StorePersistOptions{CompactionConcern: CompactionDisable})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	ss2, _ := coll2.Snapshot()
	if n := checkSnapshot(t, ss2, mirror, "reopen-partial"); n != len(mirror) {
		t.Errorf("after writer close: got %d keys, want %d", n, len(mirror))
	}
	ss2.Close()
	coll2.Close()
	store2.Close()
}

// appendTornFooter appends the beginning of a footer (magic + version + a
// bogus, too-small length) to a file, padded out to a page.  This models a
// writer that has made a footer's magic and version visible but whose length
// field is not yet the real value (for example a torn or partially written
// footer).  It returns the offset at which the torn footer starts.
func appendTornFooter(t *testing.T, fname string) int64 {
	f, err := os.OpenFile(fname, os.O_RDWR, 0600)
	if err != nil {
		t.Fatalf("open for torn footer: %v", err)
	}
	defer f.Close()

	finfo, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	pos := pageAlignCeil(finfo.Size())

	// Valid magic + version, but a length that is smaller than the fixed
	// footer framing.  A naive reader would compute a negative body size.
	footerLen := uint32(footerBegLen - 8)
	buf := make([]byte, StorePageSize)
	copy(buf, StoreMagicBeg)
	copy(buf[lenMagicBeg:], StoreMagicBeg)
	StoreEndian.PutUint32(buf[2*lenMagicBeg:], StoreVersion)
	StoreEndian.PutUint32(buf[2*lenMagicBeg+4:], footerLen)

	if _, err := f.WriteAt(buf, pos); err != nil {
		t.Fatalf("write torn footer: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("sync: %v", err)
	}
	return pos
}

// TestReadOnlyOpenToleratesTornFooter verifies that a read-only open recovers
// the last complete commit when a file contains a corrupt, not-yet-complete
// footer after it (as seen during a concurrent partial compaction that appends
// a new footer to the same file).  The corrupt footer must not crash the
// reader nor make the open fail.
func TestReadOnlyOpenToleratesTornFooter(t *testing.T) {
	dir, _ := ioutil.TempDir("", "mossStore")
	defer os.RemoveAll(dir)

	mirror := writeSegmentsAndClose(t, dir, 2, StoreOptions{})
	if len(mirror) == 0 {
		t.Fatal("expected data")
	}

	names := dirNames(t, dir)
	if len(names) != 1 {
		t.Fatalf("expected a single data file, got: %v", names)
	}
	fname := path.Join(dir, names[0])
	appendTornFooter(t, fname)

	before := dirNames(t, dir)

	ro, err := OpenStore(dir, StoreOptions{
		CollectionOptions: CollectionOptions{ReadOnly: true},
	})
	if err != nil {
		t.Fatalf("read-only open with torn footer: %v", err)
	}
	ss, _ := ro.Snapshot()
	if n := checkSnapshot(t, ss, mirror, "read-only-torn-footer"); n != len(mirror) {
		t.Errorf("read-only saw %d keys, want %d", n, len(mirror))
	}
	ss.Close()
	ro.Close()

	after := dirNames(t, dir)
	if !sameNames(before, after) {
		t.Fatalf("read-only open modified files: before=%v after=%v",
			before, after)
	}
}

// TestReadOnlyOpenLeavesFilesUntouched verifies the core invariant directly:
// a read-only open of a quiescent store never removes or rewrites files, even
// when there are stale files that a normal open would clean up.
func TestReadOnlyOpenLeavesFilesUntouched(t *testing.T) {
	dir, _ := ioutil.TempDir("", "mossStore")
	defer os.RemoveAll(dir)

	mirror := writeSegmentsAndClose(t, dir, 3, StoreOptions{})

	// Simulate compaction leftovers: extra, older files that a normal open
	// would delete.  Copy an existing file to a lower-numbered name.
	names := dirNames(t, dir)
	if len(names) == 0 {
		t.Fatal("expected at least one file")
	}
	src := path.Join(dir, names[0])
	data, err := ioutil.ReadFile(src)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	stale := path.Join(dir, FormatFName(0))
	if err := ioutil.WriteFile(stale, data, 0600); err != nil {
		t.Fatalf("write stale: %v", err)
	}

	before := dirNames(t, dir)

	ro, err := OpenStore(dir, StoreOptions{
		CollectionOptions: CollectionOptions{ReadOnly: true},
	})
	if err != nil {
		t.Fatalf("read-only open: %v", err)
	}
	ss, _ := ro.Snapshot()
	if n := checkSnapshot(t, ss, mirror, "read-only-quiescent"); n != len(mirror) {
		t.Errorf("read-only saw %d keys, want %d", n, len(mirror))
	}
	ss.Close()
	ro.Close()

	after := dirNames(t, dir)
	if !sameNames(before, after) {
		t.Fatalf("read-only open modified files: before=%v after=%v",
			before, after)
	}

	// A normal open must still be able to clean up the leftover.
	store, err := OpenStore(dir, StoreOptions{})
	if err != nil {
		t.Fatalf("normal open: %v", err)
	}
	store.Close()

	cleaned := dirNames(t, dir)
	if len(cleaned) != 1 {
		t.Fatalf("normal open should clean up stale files, files: %v", cleaned)
	}
}

// TestCompactionDoesNotAccumulateFiles runs many full compactions and checks
// that no unreferenced files accumulate on disk.
func TestCompactionDoesNotAccumulateFiles(t *testing.T) {
	dir, _ := ioutil.TempDir("", "mossStore")
	defer os.RemoveAll(dir)

	// Drive compactions through the collection's persister, using a forced
	// compaction for every persist.
	store, coll, err := OpenStoreCollection(dir, StoreOptions{},
		StorePersistOptions{CompactionConcern: CompactionForce})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	mirror := map[string]string{}
	rounds := 8
	for r := 0; r < rounds; r++ {
		b, _ := coll.NewBatch(0, 0)
		for i := 0; i < 50; i++ {
			k := fmt.Sprintf("round%02d-key%03d", r, i)
			v := fmt.Sprintf("val-%d-%d", r, i)
			b.Set([]byte(k), []byte(v))
			mirror[k] = v
		}
		if err := coll.ExecuteBatch(b, WriteOptions{}); err != nil {
			t.Fatalf("exec: %v", err)
		}
		b.Close()
		waitForPersistence(coll)
	}

	coll.Close()
	store.Close()

	// Asynchronous removal may lag; wait for it to settle to a single file.
	infos, err := waitForCompactionCleanup(dir, 10)
	if err != nil {
		t.Fatalf("wait cleanup: %v", err)
	}
	if len(infos) != 1 {
		names := make([]string, 0, len(infos))
		for _, fi := range infos {
			names = append(names, fi.Name())
		}
		t.Fatalf("expected a single live file after %d compactions, got %d: %v",
			rounds, len(infos), names)
	}

	store2, coll2, err := OpenStoreCollection(dir, StoreOptions{},
		StorePersistOptions{CompactionConcern: CompactionDisable})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	ss, _ := coll2.Snapshot()
	if n := checkSnapshot(t, ss, mirror, "reopen-after-many-compactions"); n != len(mirror) {
		t.Errorf("got %d keys, want %d", n, len(mirror))
	}
	ss.Close()
	coll2.Close()
	store2.Close()
}
