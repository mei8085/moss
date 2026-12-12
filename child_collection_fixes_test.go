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
	"testing"
	"time"
)

// The tests here regress the child-collection data-loss bugs: an untouched
// child losing keys across compaction, and a delete+recreate of the same
// child name resurrecting the prior incarnation's keys.  Both are checked
// online (before persistence drains) and after close+reopen, across the
// compaction concerns.  They also cover the supporting fixes those bugs
// depended on (ref-counted release of child lower levels so superseded
// files are reclaimed, and partial compaction of a smaller child footer).

// ccNewColl creates and starts an in-memory collection.
func ccNewColl(t *testing.T) Collection {
	t.Helper()
	m, err := NewCollection(CollectionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	return m
}

// ccExec builds a batch via fn and executes it.
func ccExec(t *testing.T, m Collection, fn func(b Batch)) {
	t.Helper()
	b, err := m.NewBatch(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	fn(b)
	if err := m.ExecuteBatch(b, WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	b.Close()
}

// ccChildGet reads key from a snapshot's named child.
func ccChildGet(t *testing.T, ss Snapshot, child, key string) (
	val []byte, hasChild bool) {
	t.Helper()
	cs, err := ss.ChildCollectionSnapshot(child)
	if err != nil {
		t.Fatal(err)
	}
	if cs == nil {
		return nil, false
	}
	defer cs.Close()
	v, err := cs.Get([]byte(key), ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return v, true
}

func ccOpenStore(t *testing.T, dir string, concern CompactionConcern,
	so StoreOptions) (*Store, Collection) {
	t.Helper()
	store, coll, err := OpenStoreCollection(dir, so,
		StorePersistOptions{CompactionConcern: concern})
	if err != nil {
		t.Fatal(err)
	}
	return store, coll
}

// ccWait waits (bounded) for the collection's dirty ops to drain.
func ccWait(t *testing.T, m Collection) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, err := m.Stats()
		if err == nil && st.CurDirtyOps <= 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("persistence did not drain (CurDirtyOps=%d)", st.CurDirtyOps)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestChildSameBatchDelRecreateStale regresses the same-batch child
// delete+recreate collision: DelChildCollection(name) followed by
// NewChildCollectionBatch(name) in ONE batch used to lose the delete (both
// fought over one map slot), so the recreated child merged onto the prior
// incarnation's keys.  Deletes are now first-class batch content.
func TestChildSameBatchDelRecreateStale(t *testing.T) {
	for _, mergeBetween := range []bool{false, true} {
		mergeBetween := mergeBetween
		name := "noMerge"
		if mergeBetween {
			name = "mergeAll"
		}
		t.Run(name, func(t *testing.T) {
			m := ccNewColl(t)
			defer m.Close()
			mc := m.(*collection)

			step := func(fn func(b Batch)) {
				ccExec(t, m, fn)
				if mergeBetween {
					mc.NotifyMerger("mergeAll", true)
				}
			}

			step(func(b Batch) {
				cb, _ := b.NewChildCollectionBatch("A", BatchOptions{})
				cb.Set([]byte("old"), []byte("1"))
			})
			// Same batch: wipe A, then repopulate it.
			step(func(b Batch) {
				_ = b.DelChildCollection("A")
				cb, _ := b.NewChildCollectionBatch("A", BatchOptions{})
				cb.Set([]byte("new"), []byte("2"))
			})

			ss, _ := m.Snapshot()
			defer ss.Close()
			if v, has := ccChildGet(t, ss, "A", "new"); !has || string(v) != "2" {
				t.Fatalf("new = %q has=%v, want 2", v, has)
			}
			if v, _ := ccChildGet(t, ss, "A", "old"); v != nil {
				t.Fatalf("stale old = %q, want nil", v)
			}
		})
	}
}

// TestChildSameBatchNewThenDel: New-then-Del of the same child in one batch
// leaves the child gone (the delete wins).
func TestChildSameBatchNewThenDel(t *testing.T) {
	m := ccNewColl(t)
	defer m.Close()

	ccExec(t, m, func(b Batch) {
		cb, _ := b.NewChildCollectionBatch("A", BatchOptions{})
		cb.Set([]byte("old"), []byte("1"))
	})
	ccExec(t, m, func(b Batch) {
		cb, _ := b.NewChildCollectionBatch("A", BatchOptions{})
		cb.Set([]byte("new"), []byte("2"))
		_ = b.DelChildCollection("A")
	})

	ss, _ := m.Snapshot()
	defer ss.Close()
	if _, has := ccChildGet(t, ss, "A", "new"); has {
		t.Fatal("new-then-del: child A should be gone")
	}
}

// TestChildStoreDeleteRecreateBeforePersist regresses an online stale-read:
// after the prior incarnation was PERSISTED, a delete+recreate of the same
// child name must not read back the persisted (stale) incarnation's keys
// before the recreate itself has been persisted.  The read path now applies
// the same incarnation check the merge/persist paths do.
func TestChildStoreDeleteRecreateBeforePersist(t *testing.T) {
	for _, inOneBatch := range []bool{true, false} {
		inOneBatch := inOneBatch
		t.Run(fmt.Sprintf("oneBatch=%v", inOneBatch), func(t *testing.T) {
			dir := t.TempDir()
			store, m := ccOpenStore(t, dir, CompactionDisable,
				DefaultStoreOptions)
			defer store.Close()
			defer m.Close()

			ccExec(t, m, func(b Batch) {
				b.Set([]byte("marker"), []byte("1"))
				cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
				cb.Set([]byte("old"), []byte("1"))
			})
			ccWait(t, m)

			if inOneBatch {
				ccExec(t, m, func(b Batch) {
					b.Set([]byte("marker"), []byte("2"))
					_ = b.DelChildCollection("c")
					cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
					cb.Set([]byte("new"), []byte("2"))
				})
			} else {
				ccExec(t, m, func(b Batch) {
					b.Set([]byte("marker"), []byte("2"))
					_ = b.DelChildCollection("c")
				})
				ccExec(t, m, func(b Batch) {
					b.Set([]byte("marker"), []byte("3"))
					cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
					cb.Set([]byte("new"), []byte("2"))
				})
			}

			// Online read, before the recreate is persisted.
			ss, _ := m.Snapshot()
			defer ss.Close()
			if v, has := ccChildGet(t, ss, "c", "new"); !has || string(v) != "2" {
				t.Fatalf("online new = %q has=%v, want 2", v, has)
			}
			if v, _ := ccChildGet(t, ss, "c", "old"); v != nil {
				t.Fatalf("online stale old = %q, want nil", v)
			}
		})
	}
}

// TestChildStoreCompactionKeepsChildData regresses an untouched child losing
// keys across compaction: mergeSegStacks compared a child footer's incarNum
// to the PARENT stack's (always unequal), dropping the child's persisted
// segments on every compaction, and wrote compaction footers with incarNum 0
// (so the next compaction dropped the rest).  Each child key is distinct and
// written once, so a dropped segment shows up as a missing key.  Exercised
// under both leveled (Allow) and full (Force) compaction.
func TestChildStoreCompactionKeepsChildData(t *testing.T) {
	for _, concern := range []CompactionConcern{CompactionAllow,
		CompactionForce} {
		concern := concern
		t.Run(fmt.Sprintf("concern%d", concern), func(t *testing.T) {
			dir := t.TempDir()
			so := StoreOptions{
				CompactionPercentage:       100, // never fall back to append-only
				CompactionLevelMaxSegments: 2,
				CompactionLevelMultiplier:  100000,
			}
			store, coll := ccOpenStore(t, dir, concern, so)
			defer store.Close()
			defer coll.Close()

			numBatches := 20
			for bi := 0; bi < numBatches; bi++ {
				bi := bi
				ccExec(t, coll, func(b Batch) {
					b.Set([]byte(fmt.Sprintf("t%d", bi)), []byte("v"))
					cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
					cb.Set([]byte(fmt.Sprintf("ck%d", bi)), []byte("cv"))
				})
				ccWait(t, coll)
			}

			sstats, err := store.Stats()
			if err != nil {
				t.Fatal(err)
			}
			if c, _ := sstats["total_compactions"].(uint64); c == 0 {
				t.Fatalf("expected >0 compactions (test not exercising the bug)")
			}

			ss, _ := coll.Snapshot()
			defer ss.Close()
			for bi := 0; bi < numBatches; bi++ {
				if v, has := ccChildGet(t, ss, "c",
					fmt.Sprintf("ck%d", bi)); !has || string(v) != "cv" {
					t.Fatalf("child c ck%d = %q has=%v after compaction",
						bi, v, has)
				}
			}
			for bi := 0; bi < numBatches; bi++ {
				if v, _ := ss.Get([]byte(fmt.Sprintf("t%d", bi)),
					ReadOptions{}); string(v) != "v" {
					t.Fatalf("top t%d = %q, want v", bi, v)
				}
			}
		})
	}
}

// TestChildConcurrentCompactionUntouched fixes the headline report: a
// top-level collection with continuous writes and concurrent compactions,
// where an untouched child collection lost its keys.  The child's keys (and
// the top-level keys) must survive both online reads during compaction and a
// close+reopen.
func TestChildConcurrentCompactionUntouched(t *testing.T) {
	dir := t.TempDir()
	so := DefaultStoreOptions
	so.CompactionPercentage = 100
	so.CompactionLevelMaxSegments = 2
	so.CompactionLevelMultiplier = 100000
	store, m := ccOpenStore(t, dir, CompactionAllow, so)

	ccExec(t, m, func(b Batch) {
		cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
		cb.Set([]byte("ck1"), []byte("v1"))
		cb.Set([]byte("ck2"), []byte("v2"))
	})
	ccWait(t, m)

	for i := 0; i < 60; i++ {
		i := i
		ccExec(t, m, func(b Batch) {
			b.Set([]byte(fmt.Sprintf("k%d", i)), []byte("v"))
		})
		ccWait(t, m)
	}

	st, _ := store.Stats()
	if st["total_compactions"].(uint64) == 0 {
		t.Fatalf("test did not compact")
	}

	ss, _ := m.Snapshot()
	for _, ck := range []string{"ck1", "ck2"} {
		want := map[string]string{"ck1": "v1", "ck2": "v2"}[ck]
		if v, has := ccChildGet(t, ss, "c", ck); !has ||
			string(v) != want {
			ss.Close()
			t.Fatalf("online child %s = %q has=%v, want %s", ck, v, has, want)
		}
	}
	for i := 0; i < 60; i++ {
		if v, _ := ss.Get([]byte(fmt.Sprintf("k%d", i)),
			ReadOptions{}); string(v) != "v" {
			ss.Close()
			t.Fatalf("top k%d = %q, want v", i, v)
		}
	}
	ss.Close()
	m.Close()
	store.Close()

	store2, m2 := ccOpenStore(t, dir, CompactionAllow, so)
	defer store2.Close()
	defer m2.Close()
	ss2, _ := m2.Snapshot()
	defer ss2.Close()
	for ck, want := range map[string]string{"ck1": "v1", "ck2": "v2"} {
		if v, has := ccChildGet(t, ss2, "c", ck); !has ||
			string(v) != want {
			t.Fatalf("reopen child %s = %q has=%v, want %s", ck, v, has, want)
		}
	}
	for i := 0; i < 60; i++ {
		if v, _ := ss2.Get([]byte(fmt.Sprintf("k%d", i)),
			ReadOptions{}); string(v) != "v" {
			t.Fatalf("reopen top k%d = %q, want v", i, v)
		}
	}
}

// TestChildStoreUntouchedAcrossFullCompaction: a child written once, then
// only top-level writes and compactions (including an idle, higher==nil
// full compaction), keeps its keys online and after an immediate reopen.
func TestChildStoreUntouchedAcrossFullCompaction(t *testing.T) {
	for _, concern := range []CompactionConcern{CompactionForce,
		CompactionAllow} {
		concern := concern
		t.Run(fmt.Sprintf("concern%d", concern), func(t *testing.T) {
			dir := t.TempDir()
			so := DefaultStoreOptions
			so.CompactionPercentage = 100
			so.CompactionLevelMaxSegments = 2
			so.CompactionLevelMultiplier = 100000
			store, m := ccOpenStore(t, dir, concern, so)

			ccExec(t, m, func(b Batch) {
				b.Set([]byte("marker"), []byte("0"))
				cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
				cb.Set([]byte("ck"), []byte("cv"))
			})
			ccWait(t, m)
			for i := 1; i <= 30; i++ {
				i := i
				ccExec(t, m, func(b Batch) {
					b.Set([]byte(fmt.Sprintf("t%d", i)), []byte("v"))
				})
				ccWait(t, m)
			}
			if concern == CompactionForce {
				// Idle full compaction with no incoming data.
				ss, err := store.Persist(nil, StorePersistOptions{
					CompactionConcern: CompactionForce})
				if err != nil {
					t.Fatal(err)
				}
				ss.Close()
			}
			if st, _ := store.Stats(); st["total_compactions"].(uint64) == 0 {
				t.Fatalf("test did not compact")
			}

			ss, _ := m.Snapshot()
			if v, has := ccChildGet(t, ss, "c", "ck"); !has ||
				string(v) != "cv" {
				ss.Close()
				t.Fatalf("online untouched ck = %q has=%v, want cv", v, has)
			}
			ss.Close()
			m.Close()
			store.Close()

			store2, m2 := ccOpenStore(t, dir, concern, so)
			defer store2.Close()
			defer m2.Close()
			ss2, _ := m2.Snapshot()
			defer ss2.Close()
			if v, has := ccChildGet(t, ss2, "c", "ck"); !has ||
				string(v) != "cv" {
				t.Fatalf("reopen untouched ck = %q has=%v, want cv", v, has)
			}
			for i := 1; i <= 30; i++ {
				if v, _ := ss2.Get([]byte(fmt.Sprintf("t%d", i)),
					ReadOptions{}); string(v) != "v" {
					t.Fatalf("t%d = %q, want v", i, v)
				}
			}
		})
	}
}

// TestChildStoreHeldSnapshotUnchanged: a read snapshot taken before a
// delete+recreate of a child and before compactions must keep showing the
// data it was taken at, even as the live collection changes.
func TestChildStoreHeldSnapshotUnchanged(t *testing.T) {
	dir := t.TempDir()
	store, m := ccOpenStore(t, dir, CompactionDisable, DefaultStoreOptions)
	defer store.Close()
	defer m.Close()

	ccExec(t, m, func(b Batch) {
		b.Set([]byte("top"), []byte("v0"))
		cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
		cb.Set([]byte("old"), []byte("1"))
	})
	ccWait(t, m)

	held, _ := m.Snapshot()
	defer held.Close()

	ccExec(t, m, func(b Batch) {
		b.Set([]byte("top"), []byte("v1"))
		_ = b.DelChildCollection("c")
	})
	ccWait(t, m)
	ccExec(t, m, func(b Batch) {
		cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
		cb.Set([]byte("new"), []byte("2"))
	})
	ccWait(t, m)

	// The held snapshot is unaffected by the delete+recreate.
	if v, _ := held.Get([]byte("top"), ReadOptions{}); string(v) != "v0" {
		t.Fatalf("held top = %q, want v0", v)
	}
	if v, has := ccChildGet(t, held, "c", "old"); !has ||
		string(v) != "1" {
		t.Fatalf("held child old = %q has=%v, want 1", v, has)
	}
	if v, _ := ccChildGet(t, held, "c", "new"); v != nil {
		t.Fatalf("held child saw new = %q, want nil", v)
	}

	// The live collection reflects the recreate and keeps the top-level.
	ss, _ := m.Snapshot()
	defer ss.Close()
	if v, _ := ss.Get([]byte("top"), ReadOptions{}); string(v) != "v1" {
		t.Fatalf("live top = %q, want v1", v)
	}
	if v, _ := ccChildGet(t, ss, "c", "old"); v != nil {
		t.Fatalf("live child old = %q, want nil", v)
	}
	if v, has := ccChildGet(t, ss, "c", "new"); !has ||
		string(v) != "2" {
		t.Fatalf("live child new = %q has=%v, want 2", v, has)
	}
}

// TestChildStoreUntouchedAcrossPersists: a child written once (then only
// top-level writes) keeps its keys online and after reopen, for every
// compaction concern.
func TestChildStoreUntouchedAcrossPersists(t *testing.T) {
	for _, concern := range []CompactionConcern{CompactionDisable,
		CompactionAllow, CompactionForce} {
		concern := concern
		t.Run(fmt.Sprintf("concern%d", concern), func(t *testing.T) {
			dir := t.TempDir()
			store, m := ccOpenStore(t, dir, concern, DefaultStoreOptions)
			ccExec(t, m, func(b Batch) {
				b.Set([]byte("marker"), []byte("0"))
				cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
				cb.Set([]byte("ck"), []byte("cv"))
			})
			ccWait(t, m)

			for i := 1; i <= 5; i++ {
				i := i
				ccExec(t, m, func(b Batch) {
					b.Set([]byte(fmt.Sprintf("t%d", i)), []byte("v"))
				})
				ccWait(t, m)
			}

			ss, _ := m.Snapshot()
			if v, has := ccChildGet(t, ss, "c", "ck"); !has ||
				string(v) != "cv" {
				t.Fatalf("online untouched ck = %q has=%v, want cv", v, has)
			}
			ss.Close()

			m.Close()
			store.Close()
			store2, m2 := ccOpenStore(t, dir, concern, DefaultStoreOptions)
			defer store2.Close()
			defer m2.Close()
			ss2, _ := m2.Snapshot()
			defer ss2.Close()
			if v, has := ccChildGet(t, ss2, "c", "ck"); !has ||
				string(v) != "cv" {
				t.Fatalf("reopen untouched ck = %q has=%v, want cv", v, has)
			}
			for i := 1; i <= 5; i++ {
				if v, _ := ss2.Get([]byte(fmt.Sprintf("t%d", i)),
					ReadOptions{}); string(v) != "v" {
					t.Fatalf("t%d = %q, want v", i, v)
				}
			}
		})
	}
}

// TestChildStoreDeleteRecreateCompaction: a delete+recreate of a child,
// across every compaction concern, must not resurrect the prior
// incarnation's keys -- online or after reopen.
func TestChildStoreDeleteRecreateCompaction(t *testing.T) {
	for _, concern := range []CompactionConcern{CompactionDisable,
		CompactionAllow, CompactionForce} {
		concern := concern
		t.Run(fmt.Sprintf("concern%d", concern), func(t *testing.T) {
			dir := t.TempDir()
			store, m := ccOpenStore(t, dir, concern, DefaultStoreOptions)
			ccExec(t, m, func(b Batch) {
				b.Set([]byte("marker"), []byte("1"))
				cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
				cb.Set([]byte("old"), []byte("1"))
			})
			ccWait(t, m)
			ccExec(t, m, func(b Batch) {
				b.Set([]byte("marker"), []byte("2"))
				_ = b.DelChildCollection("c")
			})
			ccWait(t, m)
			ccExec(t, m, func(b Batch) {
				b.Set([]byte("marker"), []byte("3"))
				cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
				cb.Set([]byte("new"), []byte("2"))
			})
			ccWait(t, m)

			ss, _ := m.Snapshot()
			if v, has := ccChildGet(t, ss, "c", "new"); !has ||
				string(v) != "2" {
				t.Fatalf("online new = %q has=%v, want 2", v, has)
			}
			if v, _ := ccChildGet(t, ss, "c", "old"); v != nil {
				t.Fatalf("online stale old = %q, want nil", v)
			}
			ss.Close()

			m.Close()
			store.Close()
			store2, m2 := ccOpenStore(t, dir, concern, DefaultStoreOptions)
			defer store2.Close()
			defer m2.Close()
			ss2, _ := m2.Snapshot()
			defer ss2.Close()
			if v, has := ccChildGet(t, ss2, "c", "new"); !has ||
				string(v) != "2" {
				t.Fatalf("reopen new = %q has=%v, want 2", v, has)
			}
			if v, _ := ccChildGet(t, ss2, "c", "old"); v != nil {
				t.Fatalf("reopen stale old = %q, want nil", v)
			}
		})
	}
}

// TestChildStoreSameBatchDelRecreate: a same-batch delete+recreate of a
// child must not resurrect the prior incarnation's keys after persist+reopen.
func TestChildStoreSameBatchDelRecreate(t *testing.T) {
	dir := t.TempDir()

	store, m := ccOpenStore(t, dir, CompactionAllow, DefaultStoreOptions)
	ccExec(t, m, func(b Batch) {
		b.Set([]byte("marker"), []byte("1"))
		cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
		cb.Set([]byte("old"), []byte("1"))
	})
	ccWait(t, m)
	ccExec(t, m, func(b Batch) {
		b.Set([]byte("marker"), []byte("2"))
		_ = b.DelChildCollection("c")
		cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
		cb.Set([]byte("new"), []byte("2"))
	})
	ccWait(t, m)
	m.Close()
	store.Close()

	store2, m2 := ccOpenStore(t, dir, CompactionAllow, DefaultStoreOptions)
	defer store2.Close()
	defer m2.Close()

	ss, _ := m2.Snapshot()
	defer ss.Close()
	if v, has := ccChildGet(t, ss, "c", "new"); !has || string(v) != "2" {
		t.Fatalf("after reopen same-batch recreate new = %q has=%v, want 2",
			v, has)
	}
	if v, _ := ccChildGet(t, ss, "c", "old"); v != nil {
		t.Fatalf("after reopen same-batch recreate leaked stale old = %q", v)
	}
}

// TestChildStorePartialCompaction regresses partial/leveled compaction
// applying the top-level splicePoint to a child footer with an independent
// (smaller) segment count -> out-of-range panic or mis-split.  Driven
// directly for a deterministic partial compaction: 3 top-level segments,
// child c with only 1.
func TestChildStorePartialCompaction(t *testing.T) {
	dir := t.TempDir()
	spo := StorePersistOptions{CompactionConcern: CompactionDisable}
	store, coll, err := OpenStoreCollection(dir, DefaultStoreOptions, spo)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	defer coll.Close()
	m := coll.(*collection)

	for i := 0; i < 3; i++ {
		i := i
		ccExec(t, coll, func(b Batch) {
			b.Set([]byte(fmt.Sprintf("t%d", i)), []byte("v"))
			if i == 0 {
				cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
				cb.Set([]byte("ck"), []byte("cv"))
			}
		})
		ccWait(t, coll)
	}

	// Final (unpersisted) batch touches top-level AND child c, so the
	// "higher" snapshot carries child c into the compaction.
	b, _ := coll.NewBatch(0, 0)
	b.Set([]byte("t3"), []byte("v"))
	cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
	cb.Set([]byte("ck2"), []byte("cv2"))
	bx := b.(*batch)
	b.Close()

	m.m.Lock()
	ssNew := m.buildStackDirtyTop(bx, m.stackDirtyTop)
	m.m.Unlock()

	footer, err := store.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer footer.DecRef()

	// splicePoint=2 exceeds child c's single segment: pre-fix this panics
	// (slice bounds out of range) in the child recursion of mergeSegStacks.
	if err = store.compact(footer, 2, ssNew, spo); err != nil {
		t.Fatal(err)
	}

	ss, _ := store.Snapshot()
	defer ss.Close()
	if v, has := ccChildGet(t, ss, "c", "ck"); !has || string(v) != "cv" {
		t.Fatalf("child c ck = %q has=%v, want cv", v, has)
	}
	if v, has := ccChildGet(t, ss, "c", "ck2"); !has || string(v) != "cv2" {
		t.Fatalf("child c ck2 = %q has=%v, want cv2", v, has)
	}
	if v, _ := ss.Get([]byte("t0"), ReadOptions{}); string(v) != "v" {
		t.Fatalf("top t0 = %q, want v", v)
	}
	if v, _ := ss.Get([]byte("t3"), ReadOptions{}); string(v) != "v" {
		t.Fatalf("top t3 = %q, want v", v)
	}
}

// TestChildStorePersistNilKeepsChildren regresses idle/full compaction with
// higher==nil rebuilding the footer from footer.ss, which carries no child
// segStacks, and so dropping all child collections.
func TestChildStorePersistNilKeepsChildren(t *testing.T) {
	dir := t.TempDir()
	store, m := ccOpenStore(t, dir, CompactionAllow, DefaultStoreOptions)
	defer store.Close()
	defer m.Close()

	ccExec(t, m, func(b Batch) {
		b.Set([]byte("t1"), []byte("v1"))
		cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
		cb.Set([]byte("ck"), []byte("cv"))
		gb, _ := cb.NewChildCollectionBatch("g", BatchOptions{})
		gb.Set([]byte("gk"), []byte("gv"))
	})
	ccWait(t, m)
	ccExec(t, m, func(b Batch) {
		b.Set([]byte("t2"), []byte("v2"))
	})
	ccWait(t, m)

	ss, err := store.Persist(nil, StorePersistOptions{
		CompactionConcern: CompactionForce})
	if err != nil {
		t.Fatal(err)
	}
	defer ss.Close()

	cs, _ := ss.ChildCollectionSnapshot("c")
	if cs == nil {
		t.Fatal("Persist(nil, CompactionForce) dropped child collection c")
	}
	defer cs.Close()
	if v, _ := cs.Get([]byte("ck"), ReadOptions{}); string(v) != "cv" {
		t.Fatalf("child c ck = %q, want cv", v)
	}
	gs, _ := cs.ChildCollectionSnapshot("g")
	if gs == nil {
		t.Fatal("Persist(nil, CompactionForce) dropped grandchild g")
	}
	defer gs.Close()
	if v, _ := gs.Get([]byte("gk"), ReadOptions{}); string(v) != "gv" {
		t.Fatalf("grandchild g gk = %q, want gv", v)
	}
}

// TestChildStoreOldSegmentsReclaimed: while a read snapshot is held, the
// pre-compaction data files must stay; once it is released, they must be
// reclaimed (which requires releasing the child collections' lower-level
// handles too, not just the top-level ones).
func TestChildStoreOldSegmentsReclaimed(t *testing.T) {
	dir := t.TempDir()
	so := StoreOptions{CompactionPercentage: 100,
		CompactionLevelMaxSegments: 2, CompactionLevelMultiplier: 100000}
	store, m := ccOpenStore(t, dir, CompactionAllow, so)
	defer store.Close()
	defer m.Close()

	ccExec(t, m, func(b Batch) {
		b.Set([]byte("t0"), []byte("v"))
		cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
		cb.Set([]byte("ck"), []byte("cv"))
	})
	ccWait(t, m)

	held, _ := m.Snapshot()

	for i := 1; i <= 20; i++ {
		i := i
		ccExec(t, m, func(b Batch) {
			b.Set([]byte(fmt.Sprintf("t%d", i)), []byte("v"))
			cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
			cb.Set([]byte(fmt.Sprintf("ck%d", i)), []byte("cv"))
		})
		ccWait(t, m)
	}

	// The held snapshot's view is unchanged by the compactions.
	if v, has := ccChildGet(t, held, "c", "ck"); !has ||
		string(v) != "cv" {
		t.Fatalf("held snapshot ck = %q has=%v, want cv", v, has)
	}
	if v, _ := held.Get([]byte("t0"), ReadOptions{}); string(v) != "v" {
		t.Fatalf("held snapshot t0 = %q, want v", v)
	}

	st1, _ := store.Stats()
	numFilesHeld := st1["num_files"].(int)
	if numFilesHeld < 2 {
		t.Fatalf("expected superseded files while held, saw %d", numFilesHeld)
	}

	held.Close()

	deadline := time.Now().Add(10 * time.Second)
	for {
		st, _ := store.Stats()
		if st["num_files"].(int) < numFilesHeld {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("superseded files not reclaimed: %d", st["num_files"].(int))
		}
		time.Sleep(5 * time.Millisecond)
	}

	ss, _ := m.Snapshot()
	defer ss.Close()
	if v, has := ccChildGet(t, ss, "c", "ck"); !has || string(v) != "cv" {
		t.Fatalf("after reclaim ck = %q has=%v, want cv", v, has)
	}
}

// TestChildStoreReopenRounds: repeated close+reopen with child writes each
// round must retain every incarnation that was persisted.
func TestChildStoreReopenRounds(t *testing.T) {
	dir := t.TempDir()
	so := StoreOptions{CompactionPercentage: 100,
		CompactionLevelMaxSegments: 2, CompactionLevelMultiplier: 100000}

	store, m := ccOpenStore(t, dir, CompactionAllow, so)
	ccExec(t, m, func(b Batch) {
		b.Set([]byte("marker"), []byte("0"))
		cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
		cb.Set([]byte("ck"), []byte("cv"))
	})
	ccWait(t, m)
	m.Close()
	store.Close()

	for round := 0; round < 5; round++ {
		round := round
		store, m = ccOpenStore(t, dir, CompactionAllow, so)
		ccExec(t, m, func(b Batch) {
			b.Set([]byte(fmt.Sprintf("t%d", round)), []byte("v"))
			cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
			cb.Set([]byte(fmt.Sprintf("ck%d", round)), []byte("cv"))
		})
		ccWait(t, m)
		ss, _ := m.Snapshot()
		if v, has := ccChildGet(t, ss, "c", "ck"); !has ||
			string(v) != "cv" {
			ss.Close()
			t.Fatalf("round %d child ck = %q has=%v, want cv", round, v, has)
		}
		for prev := 0; prev < round; prev++ {
			if v, has := ccChildGet(t, ss, "c",
				fmt.Sprintf("ck%d", prev)); !has || string(v) != "cv" {
				ss.Close()
				t.Fatalf("round %d lost ck%d = %q has=%v", round, prev, v, has)
			}
		}
		ss.Close()
		m.Close()
		store.Close()
	}

	store, m = ccOpenStore(t, dir, CompactionAllow, so)
	defer store.Close()
	defer m.Close()
	ss, _ := m.Snapshot()
	defer ss.Close()
	for round := 0; round < 5; round++ {
		if v, has := ccChildGet(t, ss, "c",
			fmt.Sprintf("ck%d", round)); !has || string(v) != "cv" {
			t.Fatalf("final round %d ck = %q has=%v", round, v, has)
		}
	}
}

// TestChildStoreReopenThenDeleteRecreateOnline: after a reopen (where child
// incarnations are re-derived by restoreCollection), a delete+recreate of
// the same child name must still not read back the persisted, prior
// incarnation's keys before the recreate is persisted.
func TestChildStoreReopenThenDeleteRecreateOnline(t *testing.T) {
	dir := t.TempDir()
	store, m := ccOpenStore(t, dir, CompactionDisable, DefaultStoreOptions)
	ccExec(t, m, func(b Batch) {
		b.Set([]byte("marker"), []byte("1"))
		cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
		cb.Set([]byte("old"), []byte("1"))
	})
	ccWait(t, m)
	m.Close()
	store.Close()

	store, m = ccOpenStore(t, dir, CompactionDisable, DefaultStoreOptions)
	defer store.Close()
	defer m.Close()

	ccExec(t, m, func(b Batch) {
		b.Set([]byte("marker"), []byte("2"))
		_ = b.DelChildCollection("c")
	})
	ccExec(t, m, func(b Batch) {
		b.Set([]byte("marker"), []byte("3"))
		cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
		cb.Set([]byte("new"), []byte("2"))
	})

	ss, _ := m.Snapshot()
	defer ss.Close()
	if v, has := ccChildGet(t, ss, "c", "new"); !has || string(v) != "2" {
		t.Fatalf("online new = %q has=%v, want 2", v, has)
	}
	if v, _ := ccChildGet(t, ss, "c", "old"); v != nil {
		t.Fatalf("online stale old = %q, want nil (resurrected after reopen)", v)
	}
}

// TestChildStoreChildOnlyPersists: child-only writes (no top-level key) must
// drain to clean via the merger+persister and survive reopen.
func TestChildStoreChildOnlyPersists(t *testing.T) {
	dir := t.TempDir()
	store, m := ccOpenStore(t, dir, CompactionAllow, DefaultStoreOptions)

	for i := 0; i < 5; i++ {
		i := i
		ccExec(t, m, func(b Batch) {
			cb, _ := b.NewChildCollectionBatch("c", BatchOptions{})
			cb.Set([]byte(fmt.Sprintf("k%d", i)), []byte("v"))
			gb, _ := cb.NewChildCollectionBatch("g", BatchOptions{})
			gb.Set([]byte("gk"), []byte("gv"))
		})
	}

	if st, _ := m.Stats(); st.CurDirtyOps == 0 {
		t.Fatal("child-only writes left CurDirtyOps=0")
	}
	ccWait(t, m)

	m.Close()
	store.Close()

	store2, m2 := ccOpenStore(t, dir, CompactionAllow, DefaultStoreOptions)
	defer store2.Close()
	defer m2.Close()
	ss, _ := m2.Snapshot()
	defer ss.Close()
	for i := 0; i < 5; i++ {
		if v, has := ccChildGet(t, ss, "c", fmt.Sprintf("k%d", i)); !has ||
			string(v) != "v" {
			t.Fatalf("after reopen child c k%d = %q has=%v, want v", i, v, has)
		}
	}
	// Grandchild survives too.
	cs, _ := ss.ChildCollectionSnapshot("c")
	if cs == nil {
		t.Fatal("child c missing after reopen")
	}
	defer cs.Close()
	gs, _ := cs.ChildCollectionSnapshot("g")
	if gs == nil {
		t.Fatal("grandchild g missing after reopen")
	}
	defer gs.Close()
	if v, _ := gs.Get([]byte("gk"), ReadOptions{}); string(v) != "gv" {
		t.Fatalf("grandchild gk = %q, want gv", v)
	}
}
