//  Copyright 2016-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package moss

import (
	"sync/atomic"
	"time"
)

// persisterRetryInterval is the minimum amount of time between
// persistence attempts after a persistence error.  It caps the retry
// rate below 20 attempts per second (a 60ms floor yields ~16.7/sec).
var persisterRetryInterval = 60 * time.Millisecond

// persisterRetryDutyFactor scales the failed-attempt duration to derive
// the retry wait.  Waiting for (factor * attemptDuration) after a
// failure keeps the persister busy for at most ~1/(1+factor) of the
// wall clock, which in turn bounds CPU usage to well under 0.2 seconds
// of CPU per elapsed second even when attempts themselves are CPU-heavy.
var persisterRetryDutyFactor = 5

// persisterRetryMaxWait caps the retry wait so that, once a fault is
// cleared, pending data is retried (and persisted) promptly -- well
// within the 5 second recovery budget, regardless of how slow the
// failing attempts were.
var persisterRetryMaxWait = 1 * time.Second

// runPersister() implements the persister task.
func (m *collection) runPersister() {
	defer func() {
		close(m.donePersisterCh)

		atomic.AddUint64(&m.stats.TotPersisterEnd, 1)
	}()

	if m.options.LowerLevelUpdate == nil {
		return
	}

OUTER:
	for {
		atomic.AddUint64(&m.stats.TotPersisterLoop, 1)

		m.m.Lock()

		for m.stackDirtyBase == nil && !m.isClosed() {
			// There's a concurrency scenario where imagine that
			// persistence takes a long time.  Also, imagine that
			// there are no more incoming batches (so, stackDirtyTop
			// is empty).
			//
			// That allows the merger to complete a merging cycle (so,
			// stackDirtyMid is non-empty with unpersisted data) and
			// the merger is now just waiting for either more incoming
			// batches or waiting to be awoken.
			//
			// So, we notify/awake the merger here so that it can feed
			// stackDirtyMid down to the persister as stackDirtyBase.
			if m.waitDirtyIncomingCh != nil && // Merger is indeed asleep.
				(m.stackDirtyMid != nil && len(m.stackDirtyMid.a) > 0) &&
				(m.stackDirtyTop == nil || len(m.stackDirtyTop.a) <= 0) {
				m.NotifyMerger("from-persister", false)
			}

			atomic.AddUint64(&m.stats.TotPersisterWaitBeg, 1)
			m.stackDirtyBaseCond.Wait()
			atomic.AddUint64(&m.stats.TotPersisterWaitEnd, 1)
		}

		stackDirtyBase := m.stackDirtyBase

		m.m.Unlock()

		if m.isClosed() {
			return
		}

		startTime := time.Now()

		atomic.AddUint64(&m.stats.TotPersisterLowerLevelUpdateBeg, 1)

		llssNext, err := m.options.LowerLevelUpdate(stackDirtyBase)
		if err != nil {
			atomic.AddUint64(&m.stats.TotPersisterLowerLevelUpdateErr, 1)

			m.Logf("collection: runPersister, LowerLevelUpdate, err: %v", err)

			m.OnError(err)

			// Rate-limit retries so that a persistently failing
			// lower-level storage cannot make the persister spin,
			// burning CPU and flooding OnError().  The wait is
			// interruptible so that Close() is not delayed.
			if !m.waitPersisterRetry(time.Since(startTime)) {
				return
			}

			continue OUTER
		}

		atomic.AddUint64(&m.stats.TotPersisterLowerLevelUpdateEnd, 1)

		var stackDirtyBasePrev *segmentStack
		var stackCleanPrev *segmentStack

		m.m.Lock()

		m.invalidateLatestSnapshotLOCKED()

		stackCleanPrev = m.stackClean
		if m.options.CachePersisted {
			m.stackClean = m.stackDirtyBase
		} else {
			m.stackClean = nil

			stackDirtyBasePrev = m.stackDirtyBase
		}
		m.stackDirtyBase = nil

		waitDirtyOutgoingCh := m.waitDirtyOutgoingCh
		m.waitDirtyOutgoingCh = nil

		llssPrev := m.lowerLevelSnapshot
		m.lowerLevelSnapshot = NewSnapshotWrapper(llssNext, nil)

		m.m.Unlock()

		if stackDirtyBasePrev != nil {
			stackDirtyBasePrev.Close()
		}

		if stackCleanPrev != nil {
			stackCleanPrev.Close()
		}

		if llssPrev != nil {
			llssPrev.Close()
		}

		if waitDirtyOutgoingCh != nil {
			close(waitDirtyOutgoingCh)
		}

		// ---------------------------------------------

		atomic.AddUint64(&m.stats.TotPersisterLoopRepeat, 1)

		m.fireEvent(EventKindPersisterProgress, time.Now().Sub(startTime))
	}

	// TODO: More advanced eviction of stackClean.
	// TODO: Timer based eviction of stackClean?
	// TODO: Randomized eviction?
	// TODO: Merging of stackClean to 1 level?
	// TODO: WaitForMerger() also considers stackClean?
	// TODO: Track popular Get() keys?
	// TODO: Track shadowing during merges for writes.
}

// waitPersisterRetry sleeps before a failed persistence attempt is
// retried.  The sleep is at least persisterRetryInterval and is scaled
// up to persisterRetryDutyFactor times the failed attempt's duration,
// which bounds the persister's CPU duty cycle even for expensive
// attempts, but never exceeds persisterRetryMaxWait so that recovery
// stays prompt.  It returns false when the collection is closing, so
// that Close() is not blocked by the retry wait.
func (m *collection) waitPersisterRetry(attemptDuration time.Duration) bool {
	wait := persisterRetryInterval
	if scaled := time.Duration(persisterRetryDutyFactor) * attemptDuration; scaled > wait {
		wait = scaled
	}
	if wait > persisterRetryMaxWait {
		wait = persisterRetryMaxWait
	}
	if wait <= 0 {
		return !m.isClosed()
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-m.stopCh:
		return false
	case <-timer.C:
		return true
	}
}
