// Copyright 2026 Tigris Data, Inc.
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	grocksdb "github.com/linxGnu/grocksdb"
	zlog "github.com/rs/zerolog/log"
	"github.com/tigrisdata/ocache/common/metrics"
	"github.com/tigrisdata/ocache/storage/keys"
	"github.com/tigrisdata/ocache/storage/merge"
	"github.com/tigrisdata/ocache/storage/metadata"
	pb "github.com/tigrisdata/ocache/storage/proto"
)

const (
	// accessBucketCleanupInterval is the interval at which we clean up old access buckets
	accessBucketCleanupInterval = 24 * time.Hour

	// accessBucketCleanupThreshold is the threshold at which we clean up old access buckets
	accessBucketCleanupThreshold = 30 * 24 * time.Hour

	// totalSizeRecalcInterval is how often the tracked total is re-derived from a
	// full metadata scan. The running total is maintained incrementally on every
	// write and delete, which is exact in the common case but can still drift: a
	// crash between the metadata write and the accounting update, or two
	// concurrent Puts of the same key both reading the same previous row. Redoing
	// the startup scan keeps any such drift bounded instead of letting it
	// accumulate for the process lifetime; it is a metadata-only scan.
	totalSizeRecalcInterval = 1 * time.Hour

	// defaultDiskReserveBytes is the free space the cleaner keeps on the cache
	// volume as an ENOSPC backstop. The logical cap (MaxDiskUsage) bounds the sum
	// of stored object lengths, but physical usage can legitimately exceed it —
	// not-yet-recompacted segment dead space, orphaned raw files, RocksDB SST
	// amplification — so a logical-only cap cannot prevent the disk filling to
	// 100%, which is terminal (RocksDB can no longer open; #204). When actual free
	// space falls below this floor the cleaner evicts regardless of the logical
	// total. Sized to absorb a burst of in-flight large-object writes (segments
	// are 256 MiB) between cleaner ticks; eviction frees raw-file bytes promptly
	// for the large-object workload this protects.
	defaultDiskReserveBytes int64 = 2 * 1024 * 1024 * 1024 // 2 GiB

	// reserveVolumeFraction caps the effective reserve at 1/N of the volume's
	// total capacity, so the fixed 2 GiB floor cannot exceed a sane share of a
	// small volume (where a 2 GiB reserve might be unachievable and would evict
	// continuously). On production-sized volumes the 2 GiB floor is the binding
	// value.
	reserveVolumeFraction int64 = 10 // 10%

	// reserveEvictSliceFraction bounds a single reserve pass to at most 1/N of the
	// current cache, so one low statfs reading can't evict everything at once; the
	// next tick re-measures and continues if free is still low. Large caches evict
	// the whole (reserve-bounded) deficit in one pass; only a small cache relative
	// to the reserve is throttled across ticks.
	reserveEvictSliceFraction int64 = 4 // 25%

	// Cap enforcement (enforceDiskLimit) is continuous and incremental rather
	// than one batch after the cap is crossed (#298). Eviction starts once the
	// tracked total passes capEvictHighWater (a fraction of MaxDiskUsage) and
	// each tick evicts a bounded slice toward capEvictLowWater, re-measuring the
	// total between ticks. In steady state the total settles between the two
	// marks and never reaches the cap, so ShedDiskRatio fires only on a genuine
	// ingest burst, and the dead bytes eviction produces arrive in small, even
	// slices for recompaction instead of one 10%-of-cap storm per pass.
	capEvictHighWater = 0.97
	capEvictLowWater  = 0.95

	// capEvictMaxSliceFraction bounds what one tick evicts to 1/N of the cap. In
	// steady state the slice is just the distance to the low-water mark (2-3% of
	// the cap: on a 1.3 TB cap about 30 GB, a few minutes of eviction, which
	// outruns any realistic ingest per tick and keeps the tick short enough for
	// the TTL sweep and the ENOSPC backstop to run on time). After a burst the
	// slice grows with the overshoot up to this bound, so convergence takes a
	// tick or two per 10% of overshoot (the former single pass evicted 10% of
	// the cap in one go).
	capEvictMaxSliceFraction int64 = 10 // 10%
)

// Cleaner is responsible for background TTL cleanup and LRU eviction
type Cleaner struct {
	storage      *Storage
	interval     time.Duration
	maxDiskUsage int64
	// diskReserveBytes is the free-space ceiling for the ENOSPC backstop; the
	// effective reserve is min(diskReserveBytes, volume/reserveVolumeFraction).
	// A field (not a flag) defaulted from the const. diskUsageFn is the (injectable,
	// for tests) statfs source. The backstop is deliberately stateless — see
	// enforceFilesystemReserve.
	diskReserveBytes int64
	diskUsageFn      func(path string) (free, total int64, ok bool)
	initialized      atomic.Bool

	// backfillPending is set when a reconcile could not fully backfill eviction-
	// index coverage (a failed batch write or a truncated scan). While set, the
	// cleanup loop re-runs the reconcile every tick — instead of waiting for the
	// hourly recalc — so uncovered keys become evictable within a tick rather than
	// up to an hour, bounding the window in which the cap cannot reclaim them.
	backfillPending atomic.Bool

	// lastSizeRecalc is owned by cleanupLoop and initialized when that loop starts.
	lastSizeRecalc time.Time
	// lastOrphanSweep is when the orphan raw-file sweep last ran; zero until the
	// startup reconcile runs it. Owned by the reconcile caller (Start, then the
	// cleanup loop), like lastSizeRecalc.
	lastOrphanSweep time.Time

	// stats
	totalSize   atomic.Int64
	cleanedKeys atomic.Int64
	evictedKeys atomic.Int64

	// background loop coordination
	closeCh chan struct{}
	wg      sync.WaitGroup

	// onTickComplete is set only by package tests and benchmarks to observe a
	// completed cleanup-loop iteration without changing the work it performs.
	onTickComplete func()
	// beforeExpiryFlush is set only by package tests: it runs just before a TTL
	// deletion batch is re-checked and written, to inject a concurrent write
	// into the window that re-check exists for (issue #256).
	beforeExpiryFlush func()
	// afterEvictCommit is set only by package tests: it runs after each eviction
	// batch commits, to observe the live total mid-pass (issue #298).
	afterEvictCommit func()
	// fenceRetention is how long a CAS-delete tombstone outlives the delete as
	// the key's fence (issue #267) before this sweep removes it. Defaults to
	// DefaultFenceRetention; StorageConfig.FenceRetention overrides.
	fenceRetention time.Duration
}

// expiryFlushBatch bounds how many expired keys a TTL deletion batch holds.
// Each key is re-read immediately before the batch is written (see
// cleanupExpiredKeys), so the batch size is the width of the window in which a
// concurrent write could still be shadowed by the delete; 100 keeps that window
// to a few hundred microseconds while a batch write stays efficient.
const expiryFlushBatch = 100

// expiryCandidate is an expired row seen by the TTL scan: the key, its metadata
// key (copied out of the iterator), and the expiry the scan saw, which the
// pre-write re-check compares against. For a tombstone the re-check also
// compares version: a fence that was moved forward since the scan is a newer
// row and must be kept (issue #267).
type expiryCandidate struct {
	key     string
	metaKey []byte
	expiry  int64
	version uint64
}

// NewCleaner creates a new Cleaner for background TTL cleanup and LRU eviction
func NewCleaner(storage *Storage, interval time.Duration, maxDiskUsage int64) *Cleaner {
	return &Cleaner{
		storage:          storage,
		interval:         interval,
		maxDiskUsage:     maxDiskUsage,
		diskReserveBytes: defaultDiskReserveBytes,
		diskUsageFn:      diskUsage,
		fenceRetention:   DefaultFenceRetention,
		closeCh:          make(chan struct{}),
	}
}

// Start launches the background cleanup goroutine
// It performs an initial size calculation synchronously to establish accurate baseline
// before any concurrent operations can modify the size
func (c *Cleaner) Start() {
	// Initial pass, synchronous (before any concurrent puts and before the loop):
	// recompute size and, when a cap is set, backfill eviction-index coverage for
	// keys written uncapped or under a prior policy (#189), so the first
	// enforcement tick sees a complete index.
	c.reconcileFromMetadata()
	c.initialized.Store(true)

	c.wg.Add(1)
	go c.cleanupLoop()
}

// Close stops the background cleanup loop and waits for it to exit
func (c *Cleaner) Close() {
	if c == nil {
		return
	}
	close(c.closeCh)

	// Wait with timeout to avoid hanging forever
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		zlog.Info().Msg("cleaner: shutdown completed")
	case <-time.After(5 * time.Second):
		zlog.Warn().Msg("cleaner: shutdown timed out after 5 seconds")
	}
}

// cleanupLoop runs periodic TTL cleanup and eviction checks
func (c *Cleaner) cleanupLoop() {
	defer c.wg.Done()

	zlog.Info().Msg("cleaner: starting background cleanup loop")

	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	// Track when we last cleaned up old buckets.
	lastBucketCleanup := time.Now()
	// Track when we last re-derived the total size from the metadata. A caller
	// may seed this before the loop starts to make the normal hourly condition due.
	if c.lastSizeRecalc.IsZero() {
		c.lastSizeRecalc = time.Now()
	}

	for {
		select {
		case <-ticker.C:
			// Correct any accumulated drift before enforcement acts on the total.
			// Also re-run promptly (every tick) while a prior backfill was left
			// incomplete, so uncovered keys become evictable within a tick rather
			// than waiting for the hourly recalc.
			if c.backfillPending.Load() || time.Since(c.lastSizeRecalc) > totalSizeRecalcInterval {
				c.calculateTotalSize()
				c.lastSizeRecalc = time.Now()
			}

			c.cleanupExpiredKeys()
			if c.maxDiskUsage > 0 {
				c.enforceDiskLimit()
				// ENOSPC backstop: evict on actual free space, independent of the
				// logical cap, so physical usage can't reach 100% (#204).
				c.enforceFilesystemReserve()
			}

			// Mirror the live totals (maintained on every write/evict) back to the
			// gauges, so ocache_disk_usage_bytes and the segment gauges track the
			// current contents instead of reflecting only the value at startup.
			c.refreshSizeMetrics()
			if c.storage != nil && c.storage.segmentManager != nil {
				c.storage.segmentManager.RefreshMetrics()
			}

			// Periodically clean up old access buckets to bound growth of the LRU
			// access index. Only under LRU: FIFO writes no access-bucket entries,
			// so the scan would be pure waste, and the FIFO index (a separate
			// keyspace) is reclaimed by its own eviction scan, not age-pruned.
			if c.storage != nil && c.storage.evictionPolicy != EvictionPolicyFIFO &&
				time.Since(lastBucketCleanup) > accessBucketCleanupInterval {
				c.cleanupOldBuckets(accessBucketCleanupThreshold)
				lastBucketCleanup = time.Now()
			}
			if c.onTickComplete != nil {
				c.onTickComplete()
			}
		case <-c.closeCh:
			zlog.Info().Msg("cleaner: background loop stopping")
			return
		}
	}
}

// fenceAgeReference is "now" for measuring a fence's age: the wall clock. A
// fence's stamp is wall-clock nanoseconds bumped monotonically, and after a
// restart stamps resume from the durably reserved ceiling, so a stamp can lead
// the clock by up to versionReservationBlock (60s). Measured against the wall
// clock, such a fence is held up to that much LONGER than the horizon; the
// alternative, measuring against the stamp source's own high-water mark, would
// age fences up to that much EARLIER after a restart, since the mark is
// initialised to the ceiling rather than to the last stamp actually issued.
// Between the two, longer is the safe direction: a small row lingers and the
// ordering it provides lasts slightly beyond the horizon, whereas earlier
// would admit a pre-delete populate inside the horizon. A backward clock step
// holds fences longer by the size of the step, for the same reason.
func (c *Cleaner) fenceAgeReference() time.Time {
	return time.Now()
}

// cleanupExpiredKeys scans for and removes expired keys
func (c *Cleaner) cleanupExpiredKeys() {
	start := time.Now()

	// committed* accumulate only entries whose batch was written successfully.
	// pending* hold the current batch's deletes until it commits, so a failed
	// Write (which leaves those keys stored) does not drop their bytes from the
	// live total — otherwise the next run would re-collect and re-subtract them,
	// skewing TotalSize and disk-limit enforcement.
	committedCleaned := 0
	var committedBytes int64
	pendingCleaned := 0
	var pendingBytes int64
	// pendingFiles holds the value metadata of expired keys deleted in the current
	// batch, so their backing files are reclaimed only after the batch's write
	// succeeds. Staging file deletion earlier would strand the file (metadata still
	// live) if the write failed — the dangling raw-file class reconciled by
	// #150/#152.
	var pendingFiles []*pb.ValueMessage
	// candidates are the expired rows the scan has seen but not yet staged for
	// deletion. They are re-read in flush, immediately before the batch is
	// written, and deleted only if still the row the scan saw (issue #256).
	var candidates []expiryCandidate

	// Track cleaner run
	metrics.CleanerRuns.WithLabelValues("ttl").Inc()

	ro := metadata.CreateReadOptions(false, false)
	defer ro.Destroy()
	wo := grocksdb.NewDefaultWriteOptions()
	defer wo.Destroy()
	it := c.storage.meta.Handle().NewIterator(ro)
	defer it.Close()

	batch := grocksdb.NewWriteBatch()
	defer batch.Destroy()

	now := time.Now().Unix()

	// flush writes the current batch and, only on success, promotes the pending
	// counts to committed. On failure the deletes did not persist, so the
	// pending counts are discarded rather than committed.
	//
	// TTL cleanup deletes entries directly via this batch (bypassing DeleteKey,
	// where explicit deletes decrement the total), so it must subtract the freed
	// bytes itself. We do it here, per committed batch, rather than once at the
	// end: that keeps the live total correct even if the scan returns early on
	// shutdown after some batches have already persisted. Without it the total
	// stays inflated by expired-but-collected entries, inflating
	// ocache_disk_usage_bytes and risking unnecessary LRU eviction in
	// enforceDiskLimit.
	flush := func(final bool) {
		label := "deletion batch"
		if final {
			label = "final deletion batch"
		}
		if c.beforeExpiryFlush != nil {
			c.beforeExpiryFlush()
		}

		// Re-check every candidate NOW, then write. The scan's view of a row can
		// be seconds old on a large cache, and a plain Delete lands at a later
		// sequence than any write that slipped in since — it would silently
		// shadow that fresh value (issue #256). A fresh row always carries a
		// different expiry (0, or a time after now, while the scan's row had one
		// at or before now), so "same expiry as the scan saw" means "same row".
		// This does not close the race — RocksDB has no conditional delete — but
		// it shrinks the window from scan-to-flush to re-read-to-write, and a
		// lost write in that sliver is just a cache miss the client refills.
		for _, cand := range candidates {
			slice, err := c.storage.meta.Handle().Get(ro, cand.metaKey)
			if err != nil {
				zlog.Debug().Err(err).Str("key", cand.key).Msg("cleaner: expiry re-check failed; retrying next sweep")
				continue
			}
			if !slice.Exists() {
				// Already deleted by someone else, who reclaimed it.
				slice.Free()
				continue
			}
			value := slice.Data()
			expiry, ok := valueMessageExpiry(value)
			if ok && expiry != cand.expiry {
				// A write replaced the row since the scan: it is live, keep it.
				slice.Free()
				metrics.CleanerExpiryRaced.Inc()
				zlog.Debug().Str("key", cand.key).Msg("cleaner: key rewritten since scan; skipping expiry")
				continue
			}
			if ok && cand.expiry == merge.TombstoneExpiry {
				// A tombstone's identity is its stamp: a CAS delete since the scan
				// moved the fence forward, and that newer fence must be kept.
				if v, _ := valueMessageVersion(value); v != cand.version {
					slice.Free()
					metrics.CleanerExpiryRaced.Inc()
					zlog.Debug().Str("key", cand.key).Msg("cleaner: fence moved since scan; keeping it")
					continue
				}
			}
			// Only expired rows need their remaining control fields to account for
			// the deletion and reclaim a raw file or segment; decode from the
			// re-read so the reclaim target is exactly the row being deleted. An
			// undecodable row is dropped outright, as the scan does for invalid
			// entries.
			valueMsg := &pb.ValueMessage{}
			decoded := ok && unmarshalValueMessageSkippingData(value, valueMsg)
			slice.Free()

			batch.Delete(cand.metaKey)
			c.storage.stageEvictionIndexDeletes(batch, ro, cand.key)
			pendingCleaned++
			if !decoded {
				continue
			}
			zlog.Debug().Str("key", cand.key).Int64("expiry", valueMsg.Expiry).Int64("now", now).Msg("cleaner: deleting expired key")
			pendingBytes += valueMsg.ValueLength

			// Defer file reclaim to after the write: the backing file is freed only
			// once this batch's write succeeds (see pendingFiles), never before.
			// Segment credit rides the same batch as the metadata delete (atomic:
			// no crash window between commit and credit); raw files are queued
			// after the batch commits, below.
			if valueMsg.ValueType == pb.ValueType_SEGMENT && valueMsg.SegmentPath != "" {
				batch.Merge(keys.MakeDeleteIndexKey(valueMsg.SegmentPath), merge.MakeDeleteIndexOperand(1, valueMsg.ValueLength))
			} else {
				pendingFiles = append(pendingFiles, valueMsg)
			}
		}
		candidates = candidates[:0]
		if batch.Count() == 0 {
			return
		}

		if err := c.storage.meta.Handle().Write(wo, batch); err != nil {
			zlog.Error().Err(err).Msgf("cleaner: failed to write %s", label)
		} else {
			// Metadata deletes are durable; only now is it safe to reclaim the
			// backing files.
			for _, vm := range pendingFiles {
				c.storage.stageFileDeletion(vm)
			}
			committedCleaned += pendingCleaned
			committedBytes += pendingBytes
			if pendingBytes > 0 {
				c.UpdateSize(-pendingBytes)
			}
		}
		pendingCleaned = 0
		pendingBytes = 0
		pendingFiles = pendingFiles[:0]
		batch.Clear()
	}

	// Walk only the metadata rows. The eviction indexes, back-references,
	// compaction and deletion queues share this database, and under LRU those
	// rows outnumber the metadata rows two to one, so walking the whole
	// keyspace read three rows for every one this sweep could act on, every
	// tick, on a cache whose row count grows with its size.
	metaPrefix := []byte(keys.MetadataPrefix)
	scanned := 0
	defer func() { metrics.CleanerRowsScanned.WithLabelValues("ttl").Add(float64(scanned)) }()
	for it.Seek(metaPrefix); it.ValidForPrefix(metaPrefix); it.Next() {
		// Check if we're shutting down
		select {
		case <-c.closeCh:
			zlog.Info().Msg("cleaner: cleanup interrupted by shutdown")
			return
		default:
		}
		scanned++
		keyBytes := it.Key().Data()

		// Extract the original user key
		key := keys.ExtractUserKey(keyBytes)

		value := it.Value().Data()

		// The usual TTL scan only needs expiry. Validate and read it directly
		// from the wire so non-expiring rows do not allocate a reconstructed
		// control message or copy their inline Data payload.
		expiry, ok := valueMessageExpiry(value)
		if !ok {
			// Invalid entry, delete it
			batch.Delete(keyBytes)
			c.storage.stageEvictionIndexDeletes(batch, ro, key)
			pendingCleaned++
			it.Key().Free()
			it.Value().Free()
			continue
		}

		if expiry > 0 {
			zlog.Debug().Str("key", key).Int64("expiry", expiry).Int64("now", now).Bool("expired", now >= expiry).Msg("cleaner: checking expiry")
		}
		if expiry > 0 && now >= expiry {
			// A tombstone is the key's FENCE (issue #267) for as long as its stamp
			// — the delete's time, in nanoseconds — is younger than the retention
			// horizon: GetWithVersion hands it out and puts are ordered against
			// it. Keep it until then. An unstamped tombstone is plain absence and
			// goes at once. Age is measured against the stamp source's own
			// timeline (fenceAgeReference), not the bare wall clock: stamps can
			// lead the clock by up to the durable reservation block after a
			// restart, which would otherwise hold a fence past the horizon.
			version, fenced := uint64(0), false
			if expiry == merge.TombstoneExpiry {
				var isTombstone bool
				version, isTombstone, _ = valueMessageTombstoneVersion(value)
				fenced = isTombstone && version != 0 && c.fenceAgeReference().Sub(time.Unix(0, int64(version))) < c.fenceRetention
			}
			if !fenced {
				// Remember the row; it is re-read and deleted in flush, not here.
				candidates = append(candidates, expiryCandidate{
					key:     key,
					metaKey: append([]byte(nil), keyBytes...),
					expiry:  expiry,
					version: version,
				})
			}
		}

		it.Key().Free()
		it.Value().Free()

		// Write batch periodically: bounded by the invalid-row deletes already
		// staged and, more tightly, by the expired keys awaiting re-check.
		if batch.Count() >= 1000 || len(candidates) >= expiryFlushBatch {
			// Check if we're shutting down before writing
			select {
			case <-c.closeCh:
				zlog.Info().Msg("cleaner: cleanup interrupted by shutdown")
				return
			default:
			}

			flush(false)
		}
	}

	// Write final batch
	if batch.Count() > 0 || len(candidates) > 0 {
		flush(true)
	}

	c.cleanedKeys.Add(int64(committedCleaned))

	// Record metrics
	duration := time.Since(start)
	metrics.CleanerDuration.WithLabelValues("ttl").Observe(float64(duration.Milliseconds()))
	metrics.CleanerKeysDeleted.WithLabelValues("ttl", "expired").Add(float64(committedCleaned))
	metrics.CleanerBytesFreed.WithLabelValues("ttl").Add(float64(committedBytes))

	zlog.Info().
		Int("scanned", scanned).
		Int("cleaned", committedCleaned).
		Int64("bytes_freed", committedBytes).
		Dur("duration_ms", duration).
		Msg("cleaner: TTL cleanup completed")
}

// calculateTotalSize re-derives the tracked total from the metadata. Thin wrapper
// retained for the hourly reconciliation caller and tests; see reconcileFromMetadata.
func (c *Cleaner) calculateTotalSize() {
	c.reconcileFromMetadata()
}

// reconcileFromMetadata scans every metadata row once, on a pinned RocksDB
// snapshot, to recompute the total size and apply it as a correction relative to
// the value the counter held when the snapshot was taken (never a plain store),
// so a write that commits during the scan keeps its incremental delta instead of
// being stomped by a scan that could not see it (#205).
//
// Whenever a cap is set it ALSO guarantees eviction-index coverage during the
// same scan. putLow indexes a key only when a cap is set at write time and only
// for the policy active then, so keys written uncapped — or under a prior policy
// before an lru<->fifo switch — have no index entry and are invisible to
// eviction: the cap can never reclaim them (#189, the state that fills the disk
// into the terminal ENOSPC of #204). Rather than a per-key lookup, this
// merge-joins the metadata rows against the active policy's back-reference rows
// — both stored sorted by the same key suffix — advancing a second iterator in
// lockstep, so coverage is checked in O(1) memory with no random reads. Any live
// key with no back-reference is given a fresh entry.
//
// Running on every reconcile (not just startup) makes coverage self-healing: a
// backfill left incomplete by a write or iterator error is finished on a later
// pass, and the merge is cheap when coverage is already complete. A concurrent
// put during an hourly pass can momentarily produce a duplicate/orphan index
// entry, which the eviction scan already validates against the back-reference
// and reclaims. Orphan back-references (no metadata row) are skipped. Backfilled
// keys are stamped at scan time, so the order among them is arbitrary but they
// become evictable.
func (c *Cleaner) reconcileFromMetadata() {
	start := time.Now()
	var totalSize int64
	backfill := c.maxDiskUsage > 0

	// Pin the scan before reading the counter: a write the scan cannot see then
	// also has its delta applied after tracked was read, so it survives.
	snapshot := c.storage.meta.Handle().NewSnapshot()
	defer c.storage.meta.Handle().ReleaseSnapshot(snapshot)
	tracked := c.totalSize.Load()

	ro := metadata.CreateReadOptions(false, false)
	defer ro.Destroy()
	ro.SetSnapshot(snapshot)
	it := c.storage.meta.Handle().NewIterator(ro)
	defer it.Close()

	// Backfill state: a second iterator over the active policy's back-reference
	// rows on the same snapshot, advanced in lockstep with the metadata rows.
	var (
		backrefIt     *grocksdb.Iterator
		backrefPrefix []byte
		wo            *grocksdb.WriteOptions
		batch         *grocksdb.WriteBatch
		now           time.Time
		backfilled    int
		writeErrs     int
		backrefBroken bool
	)
	if backfill {
		now = time.Now()
		if c.storage.evictionPolicy == EvictionPolicyFIFO {
			backrefPrefix = []byte(keys.FifoBackrefPrefix)
		} else {
			backrefPrefix = []byte(keys.AccessBucketIndexPrefix)
		}
		backrefIt = c.storage.meta.Handle().NewIterator(ro)
		defer backrefIt.Close()
		backrefIt.Seek(backrefPrefix)
		wo = grocksdb.NewDefaultWriteOptions()
		defer wo.Destroy()
		batch = grocksdb.NewWriteBatch()
		defer batch.Destroy()
	}
	flush := func() {
		if batch == nil || batch.Count() == 0 {
			return
		}
		if err := c.storage.meta.Handle().Write(wo, batch); err != nil {
			writeErrs++
			zlog.Error().Err(err).Msg("cleaner: eviction-index backfill batch write failed")
		}
		batch.Clear()
	}

	// When the orphan sweep is due (startup, then every orphanSweepInterval),
	// this scan also collects the base name of every raw file a metadata row
	// on the snapshot points at (live or expired-but-unswept: either way the
	// row still owns the file), with its payload bytes. The sweep deletes
	// nothing in this set and stats nothing in it either. Base names, not
	// paths, so a data directory that has been moved still matches. Roughly
	// 44 bytes per raw-file row, held only for this pass.
	sweepDue := c.lastOrphanSweep.IsZero() || time.Since(c.lastOrphanSweep) >= orphanSweepInterval
	var referencedRaw map[string]int64
	if sweepDue {
		referencedRaw = make(map[string]int64)
	}

	// Metadata rows only, for the same reason as the TTL sweep: the other
	// keyspaces would otherwise be read and discarded row by row.
	metaPrefix := []byte(keys.MetadataPrefix)
	scanned := 0
	defer func() { metrics.CleanerRowsScanned.WithLabelValues("reconcile").Add(float64(scanned)) }()
	for it.Seek(metaPrefix); it.ValidForPrefix(metaPrefix); it.Next() {
		// Check if we're shutting down
		select {
		case <-c.closeCh:
			zlog.Info().Msg("cleaner: metadata reconciliation interrupted by shutdown")
			flush()
			return
		default:
		}
		scanned++
		keyBytes := it.Key().Data()

		// This scan sums only value_length across every metadata row, so read
		// it directly off the wire rather than fully decoding each message —
		// that skips a Data-payload copy per inline row (up to the 64 KiB inline
		// threshold) on both the startup scan and the hourly reconciliation.
		if length, rawPath, ok := valueMessageSizeAndRawPath(it.Value().Data()); ok {
			totalSize += length
			if sweepDue && rawPath != "" {
				referencedRaw[filepath.Base(rawPath)] = length
			}
		}

		if backfill && !backrefBroken {
			userKey := keys.ExtractUserKey(keyBytes)
			covered, ok := advanceBackrefTo(backrefIt, backrefPrefix, userKey)
			switch {
			case !ok:
				// The back-reference scan errored: coverage is now unknown, so stop
				// backfilling for the rest of this pass. Treating errored-out keys as
				// uncovered would re-stamp already-indexed keys (rewriting their
				// eviction order). backfillPending triggers a full retry next tick.
				backrefBroken = true
			case !covered:
				c.stageBackfillEntry(batch, userKey, now)
				backfilled++
				if batch.Count() >= 1000 {
					flush()
				}
			}
		}

		it.Key().Free()
		it.Value().Free()
	}
	flush()

	// A truncated scan yields a partial sum; applying it would corrupt the counter
	// (under-sizing the cap and weakening the very eviction this protects). Skip
	// the correction and let the next reconcile retry the full scan.
	if err := it.Err(); err != nil {
		// The scan was truncated, so coverage may be incomplete — flag a fast retry.
		if backfill {
			c.backfillPending.Store(true)
		}
		zlog.Error().Err(err).Int("backfilled", backfilled).
			Msg("cleaner: metadata scan truncated by iterator error; skipped size correction, will retry next tick")
		return
	}
	if backfill {
		incomplete := writeErrs > 0 || backrefBroken
		if err := backrefIt.Err(); err != nil {
			incomplete = true
			zlog.Warn().Err(err).
				Msg("cleaner: back-reference scan errored; stopped backfill to avoid re-stamping indexed keys, will retry next tick")
		}
		if writeErrs > 0 {
			zlog.Warn().Int("failed_batches", writeErrs).Int("backfilled", backfilled).
				Msg("cleaner: eviction-index backfill incomplete; will retry next tick")
		}
		// While set, the cleanup loop re-runs this reconcile every tick until a
		// pass completes cleanly, so uncovered keys are reclaimable within a tick.
		c.backfillPending.Store(incomplete)
	}

	c.totalSize.Add(totalSize - tracked)

	// Publish the freshly computed size to the gauges.
	c.refreshSizeMetrics()

	event := zlog.Info().
		Int("scanned", scanned).
		Int64("total_size", totalSize).
		Int64("drift", tracked-totalSize).
		Dur("duration_ms", time.Since(start))
	if backfill {
		event = event.Int("backfilled", backfilled).Str("policy", c.storage.evictionPolicy)
	}
	event.Msg("cleaner: reconciled total storage size from metadata")

	// Only after a complete scan: a truncated one returned above, and sweeping
	// against a partial reference set would delete live files.
	// The clock advances only on a completed sweep, so one that could not read
	// the directory is retried by the next reconcile instead of in a day.
	if sweepDue && c.sweepOrphanRawFiles(referencedRaw, start) {
		c.lastOrphanSweep = time.Now()
	}
}

// advanceBackrefTo advances the sorted back-reference iterator to userKey and
// reports whether an entry for it exists (covered). ok is false only when the
// iterator is in an error state — coverage is then unknown, and the caller must
// NOT treat the key as uncovered (re-stamping an already-indexed key would
// rewrite its eviction order). Orphan back-references (a key that sorts before
// userKey, i.e. has no metadata row) are skipped. The iterator only moves
// forward, matching the ascending metadata scan, so the whole coverage check
// across a reconcile is a single linear merge — O(1) memory, no lookups.
func advanceBackrefTo(it *grocksdb.Iterator, prefix []byte, userKey string) (covered, ok bool) {
	for it.ValidForPrefix(prefix) {
		suffix := string(it.Key().Data()[len(prefix):])
		it.Key().Free()
		it.Value().Free()
		switch {
		case suffix < userKey:
			it.Next() // orphan back-reference with no metadata row; skip past it
		case suffix == userKey:
			it.Next() // consume it — each key matches at most one metadata row
			return true, true
		default: // suffix > userKey: no entry for this key; keep it for a later row
			return false, true
		}
	}
	// The prefix range ended: distinguish a genuine "no more entries" from an
	// iterator error, so a transient read failure does not masquerade as
	// "uncovered" and trigger re-stamping of the remaining keys.
	if it.Err() != nil {
		return false, false
	}
	return false, true
}

// stageBackfillEntry adds a fresh eviction-index entry for userKey to batch,
// stamped at now, for the active policy — mirroring putLow's index writes. FIFO
// goes through writeFifoIndexEntry so that if a concurrent put indexed this key
// after our snapshot (only possible on a live hourly pass), the stale entry is
// deleted via the back-reference rather than left as a duplicate. The LRU path
// leaves any superseded access-bucket entry as an orphan for later reclamation,
// exactly as putLow's LRU branch does.
func (c *Cleaner) stageBackfillEntry(batch *grocksdb.WriteBatch, userKey string, now time.Time) {
	if c.storage.evictionPolicy == EvictionPolicyFIFO {
		c.storage.writeFifoIndexEntry(batch, userKey, now)
		return
	}
	accessKey := keys.MakeBucketedAccessKey(userKey, now)
	batch.Put(accessKey, []byte{})
	batch.Put(keys.MakeBucketedAccessIndexKey(userKey), accessKey)
}

// enforceDiskLimit keeps the tracked logical total under the cap by evicting a
// bounded slice per tick once the total passes the high-water mark (#298). It
// acts BELOW the cap, so in steady state the total oscillates between the
// low- and high-water marks and never reaches MaxDiskUsage, let alone the shed
// line. The slice is the distance to the low-water mark, bounded by
// capEvictMaxSliceFraction, so a burst that pushes the total over the cap is
// worked off over successive ticks, each re-measuring the total first.
//
// The former behaviour — act only once the cap was exceeded, then run one pass
// down to 90% — left a busy node pinned at the shed line for most of each pass,
// because the total was only corrected once the whole pass finished and
// ingest never stopped.
func (c *Cleaner) enforceDiskLimit() {
	if c.maxDiskUsage <= 0 {
		return
	}
	start := time.Now()
	currentSize := c.totalSize.Load()
	highWater := int64(float64(c.maxDiskUsage) * capEvictHighWater)
	if currentSize <= highWater {
		return
	}

	lowWater := int64(float64(c.maxDiskUsage) * capEvictLowWater)
	needToEvict := currentSize - lowWater

	slice := needToEvict
	if maxSlice := c.maxDiskUsage / capEvictMaxSliceFraction; slice > maxSlice {
		slice = maxSlice
	}
	if slice <= 0 {
		return
	}

	fifo := c.storage != nil && c.storage.evictionPolicy == EvictionPolicyFIFO

	idx := lruEvictionIndex()
	if fifo {
		idx = fifoEvictionIndex()
	}
	policy := idx.policy

	// Track eviction run
	metrics.CleanerRuns.WithLabelValues(policy).Inc()

	zlog.Info().
		Int64("current", currentSize).
		Int64("max", c.maxDiskUsage).
		Int64("high_water", highWater).
		Int64("low_water", lowWater).
		Int64("need_to_evict", needToEvict).
		Int64("slice", slice).
		Str("policy", policy).
		Msg("cleaner: enforcing disk usage limit")

	evicted := c.evictByIndex(idx, slice)

	// Record metrics
	duration := time.Since(start)
	metrics.CleanerDuration.WithLabelValues(policy).Observe(float64(duration.Milliseconds()))
	// LRUEvictions is LRU-specific; FIFO eviction volume is tracked via the
	// policy-labeled CleanerKeysDeleted{fifo,disk_limit} / CleanerBytesFreed{fifo}.
	if !fifo {
		metrics.LRUEvictions.Add(float64(evicted))
	}
}

// enforceFilesystemReserve is the ENOSPC backstop: when the cache volume's
// *actual* free space (statfs) is below the reserve it evicts by the active
// policy's index, independent of the logical total. enforceDiskLimit only bounds
// the logical sum of object lengths, but physical usage can legitimately exceed
// the cap (segment dead space, orphaned raw files, SST amplification), so without
// this the disk can still fill to the terminal 100% state (#204).
//
// It evicts at most a bounded slice per tick and re-measures on the next tick,
// converging over several ticks rather than acting on the whole deficit at once.
// It deliberately keeps NO in-flight state. Freed space lags eviction (raw-file
// deletion queue, segment recompaction), but re-evicting while reclamation is
// pending is self-limiting — evicting segment entries raises their fragmentation,
// which triggers the recompaction that frees their space — and, crucially, the
// backstop can never stall on stale bookkeeping. Under-eviction risks the
// terminal ENOSPC this exists to prevent; over-eviction only costs recoverable
// cache warmth, so when in doubt it evicts.
func (c *Cleaner) enforceFilesystemReserve() {
	// The eviction indexes only exist when a cap is set, so there is nothing to
	// evict from otherwise.
	if c.maxDiskUsage <= 0 || c.storage == nil {
		return
	}

	free, total, ok := c.diskUsageFn(c.storage.diskPath)
	if !ok {
		return // statfs unavailable; treat the backstop as inactive this tick
	}
	metrics.FilesystemFreeBytes.Set(float64(free))

	// Cap the fixed reserve at a fraction of the volume so it stays achievable on
	// small volumes (otherwise free could be permanently below a 2 GiB reserve).
	reserve := c.diskReserveBytes
	if volCap := total / reserveVolumeFraction; total > 0 && volCap < reserve {
		reserve = volCap
	}
	if free >= reserve {
		return
	}

	// Bound the per-tick blast radius to a fraction of the cache so a single low
	// reading can't evict everything at once; the next tick re-measures and
	// continues if free is still low. A large cache's slice covers the whole
	// (reserve-bounded) deficit; only a small cache is throttled.
	slice := reserve - free
	if maxSlice := c.totalSize.Load() / reserveEvictSliceFraction; maxSlice > 0 && maxSlice < slice {
		slice = maxSlice
	}

	fifo := c.storage.evictionPolicy == EvictionPolicyFIFO
	idx := lruEvictionIndex()
	if fifo {
		idx = fifoEvictionIndex()
	}

	metrics.CleanerRuns.WithLabelValues(idx.policy).Inc()
	zlog.Warn().
		Int64("free", free).
		Int64("reserve", reserve).
		Int64("evict_target", slice).
		Str("policy", idx.policy).
		Msg("cleaner: filesystem free space below reserve; evicting to reclaim disk (ENOSPC backstop)")

	start := time.Now()
	evicted := c.evictByIndex(idx, slice)
	metrics.CleanerDuration.WithLabelValues(idx.policy).Observe(float64(time.Since(start).Milliseconds()))
	if !fifo {
		metrics.LRUEvictions.Add(float64(evicted))
	}
}

// UpdateSize updates the tracked total size when keys are added/removed
func (c *Cleaner) UpdateSize(delta int64) {
	c.totalSize.Add(delta)
}

// refreshSizeMetrics publishes the current tracked total size to the disk-usage
// gauges. Cheap (reads an atomic) and safe to call on every cleaner tick.
func (c *Cleaner) refreshSizeMetrics() {
	total := c.totalSize.Load()
	metrics.DiskUsageBytes.WithLabelValues("total").Set(float64(total))
	if c.maxDiskUsage > 0 {
		metrics.DiskUsageRatio.Set(float64(total) / float64(c.maxDiskUsage))
	}
}

// TotalSize returns the current tracked logical cache size in bytes (sum of
// stored object lengths), maintained live on every write and eviction.
func (c *Cleaner) TotalSize() int64 {
	return c.totalSize.Load()
}

// WaitForInitialization waits until the cleaner has completed its initial size calculation
func (c *Cleaner) WaitForInitialization() {
	for !c.initialized.Load() {
		time.Sleep(10 * time.Millisecond)
	}
}

// Stats returns cleaner statistics
func (c *Cleaner) Stats() (cleaned, evicted int64) {
	return c.cleanedKeys.Load(), c.evictedKeys.Load()
}
