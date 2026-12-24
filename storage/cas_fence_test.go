// Copyright 2026 Tigris Data, Inc.
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	grocksdb "github.com/linxGnu/grocksdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	storageErrors "github.com/tigrisdata/ocache/storage/errors"
	"github.com/tigrisdata/ocache/storage/keys"
	"github.com/tigrisdata/ocache/storage/merge"
	pb "github.com/tigrisdata/ocache/storage/proto"
	"google.golang.org/protobuf/proto"
)

// Fenced deletes (issue #267): a CAS delete's tombstone carries the delete's
// stamp, an absent read hands that stamp (or a fresh one) out as an
// observation token, and a put ordered with a token from before the delete
// loses to it. These tests are the TAG scenarios the design exists for.

func absentToken(t *testing.T, s *Storage, key string) uint64 {
	t.Helper()
	_, ver, found, err := s.GetWithVersion(key)
	require.NoError(t, err)
	require.False(t, found, "%s must read as absent", key)
	require.NotZero(t, ver, "an absent read hands out an observation token, never 0")
	return ver
}

func mismatchWith(t *testing.T, err error) uint64 {
	t.Helper()
	vm, ok := storageErrors.IsVersionMismatch(err)
	require.True(t, ok, "expected a version mismatch, got %v", err)
	return vm.CurrentVersion
}

// TestCAS_Fence_DelayedDeleteMustNotLowerFence forces a delete that issued an
// older stamp to merge after a newer invalidation. A refill holding the token
// observed between the two deletes must still lose to the newer fence.
func TestCAS_Fence_DelayedDeleteMustNotLowerFence(t *testing.T) {
	s, cleanup := createCASTestStorage(t, func(config *StorageConfig) {
		config.FenceRetention = time.Hour
	})
	defer cleanup()

	// Keep the fence well inside its retention horizon throughout this schedule.
	started := time.Now()

	const key = "delayed-delete"
	deleteAAtMerge := make(chan uint64, 1)
	resumeDeleteA := make(chan struct{})
	resumed := false
	resumeA := func() {
		if !resumed {
			close(resumeDeleteA)
			resumed = true
		}
	}
	var firstDelete atomic.Bool
	s.beforeMetaCommit = func() error {
		if firstDelete.CompareAndSwap(false, true) {
			// Delete A has issued its stamp and built its operand, but has not
			// submitted the metadata merge yet.
			deleteAAtMerge <- s.lastVersion.Load()
			<-resumeDeleteA
		}
		return nil
	}

	deleteAResult := make(chan error, 1)
	go func() { deleteAResult <- s.DeleteIfVersion(key, 0) }()
	deleteAJoined := false
	defer func() {
		resumeA()
		if !deleteAJoined {
			<-deleteAResult
		}
	}()

	var a uint64
	select {
	case a = <-deleteAAtMerge:
	case err := <-deleteAResult:
		deleteAJoined = true
		t.Fatalf("Delete A returned before reaching the merge barrier: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Delete A did not reach the merge barrier")
	}
	require.NotZero(t, a)

	// A is paused before Merge, so this absent read receives a fresh token b.
	b := absentToken(t, s, key)
	require.Greater(t, b, a)

	// B must commit before A resumes. Its tombstone carries the newer fence c.
	require.NoError(t, s.DeleteIfVersion(key, 0))
	c := absentToken(t, s, key)
	require.Greater(t, c, b)
	row, found, err := s.readRowForCAS(keys.MakeMetadataKey(key))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, int64(1), row.Expiry)
	require.Equal(t, c, row.Version)
	require.Empty(t, row.RawFilePath)
	require.Empty(t, row.SegmentPath)

	resumeA()
	errA := <-deleteAResult
	deleteAJoined = true
	aMismatch, aLost := storageErrors.IsVersionMismatch(errA)
	if errA != nil && !aLost {
		t.Fatalf("Delete A returned an unexpected operation error: %v", errA)
	}
	aCurrent := uint64(0)
	if aLost {
		aCurrent = aMismatch.CurrentVersion
	}

	retainedToken := absentToken(t, s, key)
	row, found, err = s.readRowForCAS(keys.MakeMetadataKey(key))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, int64(1), row.Expiry)
	require.Empty(t, row.RawFilePath)
	require.Empty(t, row.SegmentPath)

	_, refillErr := s.PutIfVersion(key, bytes.NewReader([]byte("stale")), 0, b)
	refillMismatch, refillLost := storageErrors.IsVersionMismatch(refillErr)
	if refillErr != nil && !refillLost {
		t.Fatalf("the ordered refill returned an unexpected operation error: %v", refillErr)
	}
	refillCurrent := uint64(0)
	if refillLost {
		refillCurrent = refillMismatch.CurrentVersion
	}
	_, finalToken, found, err := s.GetWithVersion(key)
	require.NoError(t, err)
	require.Less(t, time.Since(started), s.cleaner.fenceRetention, "the fence must remain within its retention horizon")

	if !(aLost && aCurrent == c && retainedToken == c && row.Version == c &&
		refillLost && refillCurrent == c && finalToken == c && !found) {
		t.Errorf("delayed CAS delete must preserve the newer retained fence: a=%d b=%d c=%d, delete mismatch=%t current=%d, retained=%d, refill mismatch=%t current=%d, final=%d found=%t",
			a, b, c, aLost, aCurrent, retainedToken, refillLost, refillCurrent, finalToken, found)
	}
}

// TestCAS_Fence_PopulateThatObservedAbsenceBeforeDeleteLoses: the invalidate-
// vs-populate race. A populate reads absence (token t), an invalidation lands
// on the still-missing key (fence S > t), and the populate's write carrying t
// is rejected with S. Refetching and retrying with S applies.
func TestCAS_Fence_PopulateThatObservedAbsenceBeforeDeleteLoses(t *testing.T) {
	s, cleanup := createCASTestStorage(t)
	defer cleanup()

	tok := absentToken(t, s, "k")

	// Delete-if-absent on a missing key is not a no-op: it records the fence.
	require.NoError(t, s.DeleteIfVersion("k", 0))
	fence := absentToken(t, s, "k")
	assert.Greater(t, fence, tok, "the fence is stamped after the observation")

	// Pre-delete token loses, and is told the fence.
	_, err := s.PutIfVersion("k", bytes.NewReader([]byte("stale")), 0, tok)
	assert.Equal(t, fence, mismatchWith(t, err))
	_, found, err := s.Get("k", 0, 0)
	require.NoError(t, err)
	assert.False(t, found, "the stale populate must not have landed")

	// Refetch, retry with the fence: applies.
	v, err := s.PutIfVersion("k", bytes.NewReader([]byte("fresh")), 0, fence)
	require.NoError(t, err)
	r, ver, found, err := s.GetWithVersion("k")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, v, ver)
	assert.Equal(t, "fresh", readAllString(t, r))

	// A later observation token also applies over a fence.
	require.NoError(t, s.DeleteIfVersion("k", v))
	later := absentToken(t, s, "k")
	_, err = s.PutIfVersion("k", bytes.NewReader([]byte("later")), 0, later)
	require.NoError(t, err)
}

// TestCAS_Fence_DoubleInvalidationOrdersRefill is TAG's invalidate-before-
// forward / invalidate-after-confirm pattern: v1 pre-forward, v2 post-confirm.
// A refill that observed v1 (and fetched pre-commit bytes) loses to v2; one
// that observed v2 wins. The unordered put-if-absent (0) still applies.
func TestCAS_Fence_DoubleInvalidationOrdersRefill(t *testing.T) {
	s, cleanup := createCASTestStorage(t)
	defer cleanup()

	require.NoError(t, s.DeleteIfVersion("k", 0)) // v1: pre-forward
	v1 := absentToken(t, s, "k")
	require.NoError(t, s.DeleteIfVersion("k", 0)) // v2: post-confirm
	v2 := absentToken(t, s, "k")
	assert.Greater(t, v2, v1, "a second delete moves the fence forward")

	_, err := s.PutIfVersion("k", bytes.NewReader([]byte("pre-commit bytes")), 0, v1)
	assert.Equal(t, v2, mismatchWith(t, err), "a refill that observed only v1 must lose to v2")

	_, err = s.PutIfVersion("k", bytes.NewReader([]byte("post-commit bytes")), 0, v2)
	require.NoError(t, err)
	r, _, found, err := s.GetWithVersion("k")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "post-commit bytes", readAllString(t, r))

	// A pre-fence token cannot move a fence either.
	_, cur, _, _ := s.GetWithVersion("k")
	require.NoError(t, s.DeleteIfVersion("k", cur))
	f := absentToken(t, s, "k")
	err = s.DeleteIfVersion("k", v1)
	assert.Equal(t, f, mismatchWith(t, err))
	// The fence token itself moves it.
	require.NoError(t, s.DeleteIfVersion("k", f))
	assert.Greater(t, absentToken(t, s, "k"), f)

	// put-if-absent stays the explicit unordered path.
	_, err = s.PutIfVersion("k", bytes.NewReader([]byte("unordered")), 0, 0)
	require.NoError(t, err)
}

// TestCAS_Fence_DeleteIfAbsentOverExpiredRowFencesAndReclaims: expiry itself
// is unfenced (an expired row reads with a fresh token, and 0 recreates), but
// a delete-if-absent over the expired row records a fence AND, because the
// tombstone is ref-less, owns the reclaim of the expired row's bytes.
func TestCAS_Fence_DeleteIfAbsentOverExpiredRowFencesAndReclaims(t *testing.T) {
	s, cleanup := createCASTestStorage(t)
	defer cleanup()

	// A raw-file row that has expired, with a real file behind it.
	path := filepath.Join(s.diskPath, "files", "expired-raw")
	payload := bytes.Repeat([]byte("x"), 4096)
	require.NoError(t, os.WriteFile(path, payload, 0o644))
	row, err := proto.Marshal(&pb.ValueMessage{
		ValueType: pb.ValueType_RAW_FILE, RawFilePath: path, ValueLength: int64(len(payload)),
		Expiry: 2, Version: 777,
	})
	require.NoError(t, err)
	wo := grocksdb.NewDefaultWriteOptions()
	defer wo.Destroy()
	require.NoError(t, s.meta.Handle().Put(wo, keys.MakeMetadataKey("e"), row))
	s.cleaner.totalSize.Add(int64(len(payload)))

	tok := absentToken(t, s, "e")
	require.NoError(t, s.DeleteIfVersion("e", 0))
	fence := absentToken(t, s, "e")
	assert.Greater(t, fence, tok)

	assert.Zero(t, s.TotalSize(), "the delete accounts for the expired row it tombstoned")
	assert.Eventually(t, func() bool { _, err := os.Stat(path); return err != nil }, 10*time.Second, 50*time.Millisecond,
		"the expired row's file is reclaimed by the delete, not left for the sweep")

	_, err = s.PutIfVersion("e", bytes.NewReader([]byte("stale")), 0, tok)
	assert.Equal(t, fence, mismatchWith(t, err), "a populate that observed the expired row before the delete loses")
	_, err = s.PutIfVersion("e", bytes.NewReader([]byte("fresh")), 0, fence)
	require.NoError(t, err)
}

func TestCAS_Fence_DeleteIfAbsentAfterExpiredRowPurge(t *testing.T) {
	s, cleanup := createCASTestStorage(t)
	defer cleanup()

	const key = "expired-purge"
	path := filepath.Join(s.diskPath, "files", "missing")
	row, err := proto.Marshal(&pb.ValueMessage{
		ValueType: pb.ValueType_RAW_FILE, RawFilePath: path, ValueLength: 4096,
		Expiry: 2, Version: 777,
	})
	require.NoError(t, err)
	wo := grocksdb.NewDefaultWriteOptions()
	defer wo.Destroy()
	require.NoError(t, s.meta.Handle().Put(wo, keys.MakeMetadataKey(key), row))

	tok := absentToken(t, s, key)
	s.beforeMetaCommit = func() error {
		// The delete has translated expected 0 to 777, but now only an
		// unstamped tombstone remains.
		s.purgeDanglingRawFile(key, path)
		got, found, err := s.readRowForCAS(keys.MakeMetadataKey(key))
		require.NoError(t, err)
		require.True(t, found)
		require.True(t, merge.IsTombstone(got))
		require.Zero(t, got.Version)
		return nil
	}
	require.NoError(t, s.DeleteIfVersion(key, 0))
	s.beforeMetaCommit = nil
	fence := absentToken(t, s, key)
	_, err = s.PutIfVersion(key, bytes.NewBufferString("stale"), 0, tok)
	assert.Equal(t, fence, mismatchWith(t, err))
}

// TestCAS_Fence_RetainedBySweepThenAgedOut: the TTL sweep keeps a fence for
// the retention horizon and removes it after. Past the horizon the key has no
// history: any token applies (the documented ABA the horizon bounds).
func TestCAS_Fence_RetainedBySweepThenAgedOut(t *testing.T) {
	s, cleanup := createCASTestStorage(t)
	defer cleanup()

	tok := absentToken(t, s, "k")
	require.NoError(t, s.DeleteIfVersion("k", 0))
	fence := absentToken(t, s, "k")

	s.cleaner.cleanupExpiredKeys()
	assert.Equal(t, fence, absentToken(t, s, "k"), "a fence younger than the retention horizon survives the sweep")
	_, err := s.PutIfVersion("k", bytes.NewReader([]byte("stale")), 0, tok)
	assert.Equal(t, fence, mismatchWith(t, err))

	s.cleaner.fenceRetention = 0 // age every fence out
	s.cleaner.cleanupExpiredKeys()
	after := absentToken(t, s, "k")
	assert.NotEqual(t, fence, after, "once aged out the key reads with a fresh token, not the fence")
	_, err = s.PutIfVersion("k", bytes.NewReader([]byte("old populate")), 0, tok)
	require.NoError(t, err, "past the horizon there is no history to order against")
}

// TestCAS_Fence_SweepKeepsFenceMovedInTheWindow: the sweep's pre-write
// re-check must compare a tombstone's stamp, not only its expiry. A fence
// moved forward between the scan and the write is a newer row and stays.
func TestCAS_Fence_SweepKeepsFenceMovedInTheWindow(t *testing.T) {
	s, cleanup := createCASTestStorage(t)
	defer cleanup()

	require.NoError(t, s.DeleteIfVersion("k", 0))
	first := absentToken(t, s, "k")
	s.cleaner.fenceRetention = 0 // the scan will pick the fence up
	moved := false
	s.cleaner.beforeExpiryFlush = func() {
		if !moved {
			moved = true
			require.NoError(t, s.DeleteIfVersion("k", 0)) // moves the fence in the window
		}
	}
	s.cleaner.cleanupExpiredKeys()
	require.True(t, moved)

	second := absentToken(t, s, "k")
	assert.Greater(t, second, first, "the fence moved in the window must survive the sweep")
}

// TestCAS_DropDeadEvictionGeneration_RefreshedEntryAndRecreate exercises the
// cleanup helper directly around the two interleavings a sequential test
// cannot produce. (1) The asynchronous LRU refresh swapped in a newer ordered
// entry for the key after the delete captured its entry but before the
// cleanup ran: the row is still this delete's tombstone, so the refreshed
// entry is dead too and must go, along with the back-reference. (2) A recreate
// landed before the cleanup: the row is no longer this delete's tombstone, so
// only the captured (dead) entry goes and the recreate's generation is left
// fully intact.
func TestCAS_DropDeadEvictionGeneration_RefreshedEntryAndRecreate(t *testing.T) {
	s, cleanup := createCASTestStorage(t) // disk cap set: LRU index and async refresh active
	defer cleanup()
	require.NotNil(t, s.accessUpdater)

	exists := func(k []byte) bool {
		slice, err := s.meta.Handle().Get(putPointReadOpts, k)
		require.NoError(t, err)
		defer slice.Free()
		return slice.Exists()
	}
	backref := keys.MakeBucketedAccessIndexKey("k")
	metaKey := keys.MakeMetadataKey("k")
	wo := grocksdb.NewDefaultWriteOptions()
	defer wo.Destroy()

	// (1) A read just before the delete queued a refresh that flushes after
	// the delete captured the old entry: the refreshed entry is older than the
	// cutoff and belongs to the dead key.
	v, err := s.PutIfVersion("k", bytes.NewReader([]byte("data")), 0, 0)
	require.NoError(t, err)
	captured := s.evictionEntryFor("k")
	require.NotNil(t, captured)
	s.accessUpdater.accessTimeLRU.Add("k", time.Now().Add(-10*time.Minute)) // past the 5-minute gate
	s.accessUpdater.UpdateNow("k")                                          // the read's refresh, stamped now
	s.FlushAccessUpdates()
	refreshed := s.evictionEntryFor("k")
	require.NotNil(t, refreshed)
	require.NotEqual(t, captured, refreshed, "the refresh must have swapped in a newer entry")
	cutoff := time.Now() // the instant before the (simulated) merge
	tomb, err := proto.Marshal(&pb.ValueMessage{Expiry: 1, Version: v + 1})
	require.NoError(t, err)
	require.NoError(t, s.meta.Handle().Put(wo, metaKey, tomb))
	s.dropDeadEvictionGeneration("k", cutoff, captured)
	assert.False(t, exists(captured))
	assert.False(t, exists(refreshed), "the refreshed entry belongs to the dead key and must go")
	assert.False(t, exists(backref), "and so must the back-reference")

	// (2) A recreate lands before the cleanup runs: its entry is newer than the
	// cutoff and must be left intact, back-reference included.
	fence := absentToken(t, s, "k")
	_, err = s.PutIfVersion("k", bytes.NewReader([]byte("again")), 0, fence)
	require.NoError(t, err)
	fresh := s.evictionEntryFor("k")
	require.NotNil(t, fresh)
	s.dropDeadEvictionGeneration("k", cutoff, captured) // the stale delete's cleanup runs late
	assert.True(t, exists(fresh), "a recreate's entry must be left intact")
	assert.True(t, exists(backref), "and its back-reference too")
}

// TestCAS_Fence_UnstampedTombstoneKeepsTheCallersToken: recreating over an
// unstamped tombstone (a purge, or the no-base sentinel) must carry the
// caller's observation token to the merge unchanged, so a fence that lands
// between the read and the merge still orders it out. Rewriting the token to
// the tombstone's version (0) would opt the caller out of ordering.
func TestCAS_Fence_UnstampedTombstoneKeepsTheCallersToken(t *testing.T) {
	s, cleanup := createCASTestStorage(t)
	defer cleanup()

	unstamped, err := proto.Marshal(&pb.ValueMessage{Expiry: 1})
	require.NoError(t, err)
	wo := grocksdb.NewDefaultWriteOptions()
	defer wo.Destroy()
	require.NoError(t, s.meta.Handle().Put(wo, keys.MakeMetadataKey("k"), unstamped))

	tok := absentToken(t, s, "k") // a fresh token: an unstamped tombstone is plain absence
	require.NoError(t, s.DeleteIfVersion("k", 0))
	fence := absentToken(t, s, "k")
	assert.Greater(t, fence, tok)

	_, err = s.PutIfVersion("k", bytes.NewReader([]byte("stale")), 0, tok)
	assert.Equal(t, fence, mismatchWith(t, err), "a token observed over the unstamped tombstone must lose to the later fence")
	_, err = s.PutIfVersion("k", bytes.NewReader([]byte("fresh")), 0, fence)
	require.NoError(t, err)

	// And with no fence in between, the token recreates over the unstamped tombstone.
	require.NoError(t, s.meta.Handle().Put(wo, keys.MakeMetadataKey("u"), unstamped))
	tok = absentToken(t, s, "u")
	_, err = s.PutIfVersion("u", bytes.NewReader([]byte("ok")), 0, tok)
	require.NoError(t, err)
}

// TestCAS_DeleteIfVersion_DropsOnlyTheDeadValuesEvictionEntry: a confirmed
// CAS delete removes the dead value's eviction-index generation — its ordered
// entry and the back-reference that pointed at it — so a dead key does not sit
// at the head of the eviction order for the whole retention horizon and
// nothing is left dangling for the coverage backfill to mistake for coverage.
// A recreate's own entry and back-reference are never touched.
func TestCAS_DeleteIfVersion_DropsOnlyTheDeadValuesEvictionEntry(t *testing.T) {
	s, cleanup := createCASTestStorage(t) // disk cap set: LRU index active
	defer cleanup()
	require.Greater(t, s.cleaner.maxDiskUsage, int64(0))

	exists := func(k []byte) bool {
		slice, err := s.meta.Handle().Get(putPointReadOpts, k)
		require.NoError(t, err)
		defer slice.Free()
		return slice.Exists()
	}

	v, err := s.PutIfVersion("k", bytes.NewReader([]byte("data")), 0, 0)
	require.NoError(t, err)
	dead := s.evictionEntryFor("k")
	require.NotNil(t, dead, "a won CAS put indexes the key for eviction")
	require.True(t, exists(dead))

	require.NoError(t, s.DeleteIfVersion("k", v))
	assert.False(t, exists(dead), "a confirmed CAS delete drops the dead value's ordered entry")
	assert.False(t, exists(keys.MakeBucketedAccessIndexKey("k")), "and the back-reference that pointed at it, so nothing dangles")

	// A recreate is fully covered: it has its own, different entry, and the
	// back-reference points at it.
	fence := absentToken(t, s, "k")
	_, err = s.PutIfVersion("k", bytes.NewReader([]byte("again")), 0, fence)
	require.NoError(t, err)
	fresh := s.evictionEntryFor("k")
	require.NotNil(t, fresh, "a recreated key must be indexed for eviction")
	assert.NotEqual(t, dead, fresh, "the recreate's entry is its own generation")
	assert.True(t, exists(fresh))
}

func TestExpiryFromTTL(t *testing.T) {
	now := time.Unix(1_766_529_000, 123_456_789)
	nowUnix := now.Unix()

	assert.Zero(t, expiryFromTTL(now, 0))
	assert.Zero(t, expiryFromTTL(now, -1))
	assert.Zero(t, expiryFromTTL(now, math.MinInt))

	assert.Equal(t, nowUnix+1, expiryFromTTL(now, 1))
	assert.Equal(t, nowUnix+3600, expiryFromTTL(now, 3600))

	// Crafted TTLs that previously overflowed time.Duration(ttl)*time.Second to
	// TombstoneExpiry (1), 0, or negative values must stay strictly in the future.
	for _, ttl := range []int{
		int((int64(1) << 55) + 1 - nowUnix),
		int((int64(1) << 55) - nowUnix),
		int((int64(1) << 55) - 100 - nowUnix),
		int(math.MaxInt64/int64(time.Second)) + 1,
		math.MaxInt,
	} {
		got := expiryFromTTL(now, ttl)
		assert.Greater(t, got, nowUnix, "ttl=%d must produce a future expiry", ttl)
		assert.NotEqual(t, merge.TombstoneExpiry, got, "ttl=%d must never collide with TombstoneExpiry", ttl)
	}
	assert.Equal(t, int64(math.MaxInt64), expiryFromTTL(now, math.MaxInt))

	// Even with a clock at or before the Unix epoch, positive TTLs never return
	// 0 or merge.TombstoneExpiry.
	for _, epochNow := range []time.Time{time.Unix(0, 0), time.Unix(-100, 0)} {
		got := expiryFromTTL(epochNow, 1)
		assert.Greater(t, got, merge.TombstoneExpiry)
	}
}

// TestCAS_CraftedTTL_CannotBypassEvictionOrCleanup verifies end-to-end that
// crafted large positive TTLs (which previously overflowed time.Duration into
// merge.TombstoneExpiry) produce normal future expiries that disk eviction
// reclaims, and that pre-existing forged TombstoneExpiry rows carrying live
// payloads are not protected as CAS fences by cleanupExpiredKeys.
func TestCAS_CraftedTTL_CannotBypassEvictionOrCleanup(t *testing.T) {
	for _, policy := range []string{EvictionPolicyFIFO, EvictionPolicyLRU} {
		t.Run("eviction_"+policy, func(t *testing.T) {
			const maxDisk = 64 * 1024
			s, err := NewStorageWithConfig(&StorageConfig{
				DiskPath:            t.TempDir(),
				InlineThreshold:     1024,
				CompactThreshold:    4 * 1024,
				SegmentSize:         16 * 1024 * 1024,
				MaxDiskUsage:        maxDisk,
				ShedDiskRatio:       1.0,
				EvictionPolicy:      policy,
				CleanupInterval:     time.Hour,
				DisableRecompaction: true,
			})
			require.NoError(t, err)
			defer s.Close()

			for time.Now().Nanosecond() > 800_000_000 {
				time.Sleep(50 * time.Millisecond)
			}
			now := time.Now().Unix()
			craftedTTL := int((int64(1) << 55) + 1 - now)

			// Oversized RAW_FILE conditional write with crafted TTL.
			payload := bytes.Repeat([]byte("a"), 128*1024)
			v, err := s.PutIfVersion("crafted-cas-raw", bytes.NewReader(payload), craftedTTL, 0)
			require.NoError(t, err)
			require.NotZero(t, v)

			row, found, err := s.readRowForCAS(keys.MakeMetadataKey("crafted-cas-raw"))
			require.NoError(t, err)
			require.True(t, found)
			assert.NotEqual(t, merge.TombstoneExpiry, row.Expiry)
			assert.Greater(t, row.Expiry, now)

			// Key is live and readable, and plain Put with crafted TTL is also live.
			_, ver, found, err := s.GetWithVersion("crafted-cas-raw")
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, v, ver)

			require.NoError(t, s.Put("crafted-plain-inline", bytes.NewReader([]byte("inline")), craftedTTL))
			plainRow, found, err := s.readRowForCAS(keys.MakeMetadataKey("crafted-plain-inline"))
			require.NoError(t, err)
			require.True(t, found)
			assert.NotEqual(t, merge.TombstoneExpiry, plainRow.Expiry)
			assert.Greater(t, plainRow.Expiry, now)

			require.True(t, s.OverShedRatio(), "128 KiB payload exceeds 64 KiB cap")

			// Disk eviction must reclaim the crafted-TTL write and clear shedding.
			for i := 0; i < 4 && s.TotalSize() > maxDisk; i++ {
				s.cleaner.enforceDiskLimit()
			}
			assert.LessOrEqual(t, s.TotalSize(), int64(maxDisk), "crafted TTL must not bypass disk eviction")
			assert.False(t, s.OverShedRatio(), "eviction must bring storage back below shed ratio")
		})
	}

	t.Run("cleaner_reclaims_preexisting_forged_tombstone_rows", func(t *testing.T) {
		s, err := NewStorageWithConfig(&StorageConfig{
			DiskPath:            t.TempDir(),
			InlineThreshold:     1024,
			CompactThreshold:    4 * 1024,
			SegmentSize:         16 * 1024 * 1024,
			MaxDiskUsage:        64 * 1024,
			CleanupInterval:     time.Hour,
			DisableRecompaction: true,
		})
		require.NoError(t, err)
		defer s.Close()

		// Create a genuine CAS delete fence that must stay protected.
		require.NoError(t, s.DeleteIfVersion("real-fence", 0))

		// Seed RocksDB with pre-existing forged rows (Expiry == TombstoneExpiry
		// + fresh Version + live payload/file reference).
		rawPath, _, rawLen, err := s.fileManager.Write("forged-raw", bytes.NewReader(bytes.Repeat([]byte("r"), 8*1024)))
		require.NoError(t, err)
		freshStamp, err := s.nextVersion()
		require.NoError(t, err)

		forgedRaw, err := proto.Marshal(&pb.ValueMessage{
			ValueType:   pb.ValueType_RAW_FILE,
			RawFilePath: rawPath,
			ValueLength: rawLen,
			Expiry:      merge.TombstoneExpiry,
			Version:     freshStamp,
		})
		require.NoError(t, err)
		forgedInline, err := proto.Marshal(&pb.ValueMessage{
			ValueType:   pb.ValueType_INLINE,
			Data:        []byte("forged-inline"),
			ValueLength: 13,
			Expiry:      merge.TombstoneExpiry,
			Version:     freshStamp + 1,
		})
		require.NoError(t, err)

		wo := grocksdb.NewDefaultWriteOptions()
		defer wo.Destroy()
		require.NoError(t, s.meta.Handle().Put(wo, keys.MakeMetadataKey("forged-raw"), forgedRaw))
		require.NoError(t, s.meta.Handle().Put(wo, keys.MakeMetadataKey("forged-inline"), forgedInline))
		s.cleaner.totalSize.Store(rawLen + 13)

		s.cleaner.cleanupExpiredKeys()

		_, found, err := s.readRowForCAS(keys.MakeMetadataKey("forged-raw"))
		require.NoError(t, err)
		assert.False(t, found, "forged RAW_FILE row with TombstoneExpiry must be reclaimed immediately")

		_, found, err = s.readRowForCAS(keys.MakeMetadataKey("forged-inline"))
		require.NoError(t, err)
		assert.False(t, found, "forged INLINE row with TombstoneExpiry must be reclaimed immediately")

		assert.Zero(t, s.TotalSize(), "reclaimed forged rows must release tracked disk size")

		fenceRow, found, err := s.readRowForCAS(keys.MakeMetadataKey("real-fence"))
		require.NoError(t, err)
		require.True(t, found, "genuine ref-less CAS fence must remain protected during FenceRetention")
		assert.True(t, merge.IsTombstone(fenceRow))
		assert.NotZero(t, fenceRow.Version)
	})

	t.Run("uncompacted_preupgrade_cas_put_operands_normalize_without_rollback", func(t *testing.T) {
		s, err := NewStorageWithConfig(&StorageConfig{
			DiskPath:            t.TempDir(),
			InlineThreshold:     1024,
			CompactThreshold:    4 * 1024,
			SegmentSize:         16 * 1024 * 1024,
			MaxDiskUsage:        64 * 1024,
			CleanupInterval:     time.Hour,
			DisableRecompaction: true,
		})
		require.NoError(t, err)
		defer s.Close()

		wo := grocksdb.NewDefaultWriteOptions()
		defer wo.Destroy()

		// 1. Negative-expiry uncompacted CAS_PUT over a previous row must stay
		// live (Expiry == 0) instead of rolling back to the overwritten base.
		prevBytes, err := proto.Marshal(&pb.ValueMessage{
			ValueType:   pb.ValueType_INLINE,
			Data:        []byte("reclaimed-old"),
			ValueLength: 13,
			Version:     100,
		})
		require.NoError(t, err)
		negStamp, err := s.nextVersion()
		require.NoError(t, err)
		negOp, err := proto.Marshal(&pb.ValueMessage{
			OpType:             pb.MetaOp_META_OP_CAS_PUT,
			CasExpectedVersion: 100,
			ValueType:          pb.ValueType_INLINE,
			Data:               []byte("acked-neg-expiry"),
			ValueLength:        16,
			Expiry:             -500,
			Version:            negStamp,
		})
		require.NoError(t, err)
		negMetaKey := keys.MakeMetadataKey("preupgrade-neg-cas")
		require.NoError(t, s.meta.Handle().Put(wo, negMetaKey, prevBytes))
		require.NoError(t, s.meta.Handle().Merge(wo, negMetaKey, negOp))

		row, found, err := s.readRowForCAS(negMetaKey)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, negStamp, row.Version)
		assert.Equal(t, []byte("acked-neg-expiry"), row.Data)
		assert.Zero(t, row.Expiry)

		// 2. TombstoneExpiry uncompacted CAS_PUT normalizes to Expiry=2 (expired,
		// non-fence) so it never resurrects prev and is reclaimed immediately.
		tombStamp, err := s.nextVersion()
		require.NoError(t, err)
		rawPath, _, rawLen, err := s.fileManager.Write("preupgrade-tomb-cas", bytes.NewReader(bytes.Repeat([]byte("t"), 4*1024)))
		require.NoError(t, err)
		tombOp, err := proto.Marshal(&pb.ValueMessage{
			OpType:             pb.MetaOp_META_OP_CAS_PUT,
			CasExpectedVersion: 100,
			ValueType:          pb.ValueType_RAW_FILE,
			RawFilePath:        rawPath,
			ValueLength:        rawLen,
			Expiry:             merge.TombstoneExpiry,
			Version:            tombStamp,
		})
		require.NoError(t, err)
		tombMetaKey := keys.MakeMetadataKey("preupgrade-tomb-cas")
		require.NoError(t, s.meta.Handle().Put(wo, tombMetaKey, prevBytes))
		require.NoError(t, s.meta.Handle().Merge(wo, tombMetaKey, tombOp))
		s.cleaner.totalSize.Store(rawLen)

		row, found, err = s.readRowForCAS(tombMetaKey)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, tombStamp, row.Version)
		assert.Equal(t, merge.TombstoneExpiry+1, row.Expiry)
		assert.False(t, merge.IsTombstone(row))

		s.cleaner.cleanupExpiredKeys()
		_, found, err = s.readRowForCAS(tombMetaKey)
		require.NoError(t, err)
		assert.False(t, found, "normalized TombstoneExpiry CAS_PUT must be reclaimed immediately")
		assert.Zero(t, s.TotalSize())
	})
}
