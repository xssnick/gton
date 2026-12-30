package pebblestore

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

const (
	walChildEnv = "GTON_WAL_FLUSH_CHILD"
	walChildDir = "GTON_WAL_FLUSH_DIR"
)

// THE PROPERTY the relaxed class rests on beyond the quorum argument: an unsynced
// write lands in the SAME write-ahead log as the commitments around it, so the next
// SYNCED commit flushes that log past it and makes it durable for free. If it did
// not hold, the risk would have to be described differently — an unsynced
// recoverable Pebble record would stay at risk until Pebble rotated the log.
//
// It is verified from two directions, because neither alone is enough:
//
//   - a HARD KILL of a live process, below. It proves the unsynced record is in the
//     log FILE — that the write reached the operating system rather than sitting in
//     the process's own buffer — and that reopening finds it. It does NOT prove the
//     bytes reached the platter: SIGKILL does not clear the page cache, so only a
//     machine crash could show that.
//   - the fsync ACCOUNTING in the second test: the WAL's own SyncData is called by
//     the synced commit at a file offset PAST the unsynced record, so the one fsync
//     the commitment pays for covers the payload written before it. That is the half
//     the kill cannot show.
//
// Together: the payload is in the log, and the commitment's fsync flushes the log
// through it. Which is what "durable for free" means.
func TestUnsyncedWriteSurvivesAHardKillWhenALaterSyncedWriteFollows(t *testing.T) {
	if os.Getenv(walChildEnv) == "1" {
		walFlushChild(t)

		return
	}

	dir := t.TempDir()
	runKilledChild(t, dir)

	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatalf("reopen the database the killed process left behind: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	}()

	get := func(key string) ([]byte, error) {
		value, closer, err := db.Get([]byte(key))
		if err != nil {
			return nil, err
		}
		out := append([]byte(nil), value...)

		return out, closer.Close()
	}
	// The commitment must be there: that is the whole meaning of pebble.Sync.
	if _, err = get("commitment"); err != nil {
		t.Fatalf("the SYNCED record did not survive the kill, so this environment cannot show anything: %v", err)
	}
	// And the payload written before it, without an fsync of its own.
	payload, err := get("payload")
	if err != nil {
		t.Fatalf(
			"the unsynced payload did not survive a kill followed by a synced commit: the "+
				"WAL-flush property does NOT hold here, and the risk of the relaxed class has to "+
				"be described as lasting until pebble rotates the log: %v",
			err,
		)
	}
	if len(payload) != measureWireBytes {
		t.Fatalf("recovered payload = %d bytes, want the %d written", len(payload), measureWireBytes)
	}
	// THE CONTROL that makes the result above mean something. The child also wrote a
	// payload AFTER the last synced commit, which nothing flushes the log past. On
	// this machine it did NOT survive the kill — so the survival above is the synced
	// commit's doing and not the page cache saving everything indiscriminately. It is
	// logged rather than asserted: what pebble's log writer has already handed to the
	// operating system by the time of the kill is a timing property, and a test that
	// demanded its loss would be pinning the wrong thing.
	if _, err = get("trailing"); err != nil && !errors.Is(err, pebble.ErrNotFound) {
		t.Fatalf("unexpected error reading the trailing record: %v", err)
	} else {
		t.Logf("trailing unsynced record after the last synced commit: survived=%v", err == nil)
	}
}

// runKilledChild reruns the calling test as a child process working on dir and
// returns once that process has killed itself.
func runKilledChild(t *testing.T, dir string) {
	t.Helper()

	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locate the test binary: %v", err)
	}
	childCtx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	child := exec.CommandContext(
		childCtx,
		executable,
		"-test.run",
		"^"+t.Name()+"$",
	)
	child.Env = append(os.Environ(), walChildEnv+"=1", walChildDir+"="+dir)
	child.Stdout = os.Stderr
	child.Stderr = os.Stderr
	err = child.Run()
	if childCtx.Err() != nil {
		t.Fatalf("child did not terminate itself before the parent timeout: %v", childCtx.Err())
	}

	// The child SIGKILLs itself after its writes, so there is no Close, no flush and
	// no clean shutdown of any kind — which is the point.
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("child exit = %v, want a signal: it must not have shut down cleanly", err)
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("child exit status = %v, want death by SIGKILL", exitErr)
	}
}

// walFlushChild is the process that dies. It writes the payload unsynced, a
// commitment synced, one more payload unsynced, and then kills itself.
func walFlushChild(t *testing.T) {
	dir := os.Getenv(walChildDir)
	if dir == "" {
		t.Fatal("child started without a database directory")
	}
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatalf("child open: %v", err)
	}

	commit := func(key string, value []byte, options *pebble.WriteOptions) {
		batch := db.NewIndexedBatch()
		if err := batch.Set([]byte(key), value, nil); err != nil {
			t.Fatalf("child set %s: %v", key, err)
		}
		if err := batch.Commit(options); err != nil {
			t.Fatalf("child commit %s: %v", key, err)
		}
		if err := batch.Close(); err != nil {
			t.Fatalf("child close %s: %v", key, err)
		}
	}

	commit("payload", make([]byte, measureWireBytes), pebble.NoSync)
	commit("commitment", []byte{1}, pebble.Sync)
	commit("trailing", []byte{2}, pebble.NoSync)

	// No Close, no flush, no deferred anything.
	killSelf(t)
}

func killSelf(t *testing.T) {
	if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
		t.Fatalf("child failed to kill itself: %v", err)
	}
	// Darwin can deliver this process-wide signal to another thread after Kill
	// returns. Await signal termination without a clean exit; the parent bounds it.
	for {
		time.Sleep(time.Hour)
	}
}

// A restarted engine announces a window again, and may propose a second candidate
// in it, if the cursor it had already reported as saved is gone. No synced write
// follows the cursor here, so nothing else pushes it out of the log buffer.
func TestAnnouncedWindowSurvivesAHardKill(t *testing.T) {
	session := testSession(0x71)
	if os.Getenv(walChildEnv) == "1" {
		store := openTestStore(t, os.Getenv(walChildDir))
		done := make(chan error, 1)
		journal := store.Validator().Journal(session, 4)
		journal.SaveFirstNonAnnouncedWindow(7, func(err error) { done <- err })
		if err := receiveTestResult(t, done); err != nil {
			t.Fatalf("child save window: %v", err)
		}

		// The callback does not wait for the log flusher, which only has to be
		// scheduled to hand the record to the operating system.
		time.Sleep(200 * time.Millisecond)
		killSelf(t)
	}

	dir := t.TempDir()
	runKilledChild(t, dir)

	store := openTestStore(t, dir)
	defer closeTestStore(t, store)
	bootstrap, err := store.Validator().Journal(session, 4).Bootstrap()
	if err != nil {
		t.Fatal(err)
	}
	if bootstrap.FirstNonAnnouncedWindow != 7 {
		t.Fatalf("first non-announced window = %d after a kill, want 7", bootstrap.FirstNonAnnouncedWindow)
	}
}

// The log has one fsync in flight at a time, so an fsync requested for a cursor
// or a marker would make the vote behind it wait for two.
func TestProcessKillSafeWriteDoesNotFsync(t *testing.T) {
	tracking := newOffsetTrackingFS()
	db, err := pebble.Open(t.TempDir(), &pebble.Options{FS: tracking})
	if err != nil {
		t.Fatal(err)
	}
	store := &Store{db: db, queue: make(chan writeRequest, 1), writerDone: make(chan struct{})}
	go store.runWriter()
	defer func() {
		close(store.queue)
		<-store.writerDone
		store.callbackWG.Wait()
		if closeErr := db.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	}()

	syncsBefore := tracking.walSyncCount()
	writtenBefore := tracking.walWrittenBytes()
	done := make(chan error, 1)
	if err = store.submit(writeRequest{
		durability: processKillSafe,
		apply: func(batch *pebble.Batch) error {
			return batch.Set([]byte("cursor"), []byte{1}, nil)
		},
		done: func(err error) { done <- err },
	}); err != nil {
		t.Fatal(err)
	}
	if err = receiveTestResult(t, done); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for tracking.walWrittenBytes() == writtenBefore && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if tracking.walWrittenBytes() == writtenBefore {
		t.Fatal("the record never left the process")
	}
	if syncs := tracking.walSyncCount() - syncsBefore; syncs != 0 {
		t.Fatalf("the write asked for %d log fsyncs, want none", syncs)
	}
}

// Log-only padding never fills the memtable, so nothing else would make Pebble
// start a new log and drop the padding it has collected.
func TestWalPaddingDoesNotPileUpInTheLiveLog(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	defer closeTestStore(t, store)
	// The writer goroutine reads this only after it receives a request.
	store.walPadding = walPaddingFlushBytes - 2*walBlockSize

	journal := store.Validator().Journal(testSession(0x72), 4)
	save := func(window uint32) {
		t.Helper()

		done := make(chan error, 1)
		journal.SaveFirstNonAnnouncedWindow(window, func(err error) { done <- err })
		if err := receiveTestResult(t, done); err != nil {
			t.Fatal(err)
		}
	}

	save(1)
	if size := store.db.Metrics().WAL.Size; size < walBlockSize {
		t.Fatalf("live log holds %d bytes, want the padding below the limit kept", size)
	}

	save(2)
	deadline := time.Now().Add(10 * time.Second)
	for store.db.Metrics().WAL.Size >= walBlockSize && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if size := store.db.Metrics().WAL.Size; size >= walBlockSize {
		t.Fatalf("live log still holds %d bytes after the padding limit", size)
	}

	bootstrap, err := journal.Bootstrap()
	if err != nil {
		t.Fatal(err)
	}
	if bootstrap.FirstNonAnnouncedWindow != 2 {
		t.Fatalf("first non-announced window = %d after the flush, want 2", bootstrap.FirstNonAnnouncedWindow)
	}
}

// offsetTrackingFS records, for each fsync of a file, how many bytes had been
// written to that file by then. That is what shows one fsync covering the bytes of
// a preceding unsynced commit.
type offsetTrackingFS struct {
	vfs.FS
	mu      sync.Mutex
	written map[string]int64
	syncsAt map[string][]int64
}

func newOffsetTrackingFS() *offsetTrackingFS {
	return &offsetTrackingFS{
		FS:      vfs.Default,
		written: map[string]int64{},
		syncsAt: map[string][]int64{},
	}
}

func (f *offsetTrackingFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := f.FS.Create(name, category)
	if err != nil {
		return nil, err
	}

	return &offsetTrackingFile{File: file, fs: f, name: name}, nil
}

func (f *offsetTrackingFS) note(name string, written int64) {
	f.mu.Lock()
	f.written[name] += written
	f.mu.Unlock()
}

func (f *offsetTrackingFS) noteSync(name string) {
	f.mu.Lock()
	f.syncsAt[name] = append(f.syncsAt[name], f.written[name])
	f.mu.Unlock()
}

// walSyncedBytes is how many write-ahead-log bytes have been covered by an fsync:
// the furthest synced offset of each log file, summed. Summing across files is what
// makes the answer independent of a rotation, which syncs the old log and starts a
// new one — either way the bytes are flushed.
func (f *offsetTrackingFS) walSyncedBytes() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()

	var total int64
	for name, at := range f.syncsAt {
		if filepath.Ext(name) != ".log" || len(at) == 0 {
			continue
		}
		furthest := int64(0)
		for _, offset := range at {
			if offset > furthest {
				furthest = offset
			}
		}
		total += furthest
	}

	return total
}

func (f *offsetTrackingFS) walWrittenBytes() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()

	var total int64
	for name, written := range f.written {
		if filepath.Ext(name) == ".log" {
			total += written
		}
	}

	return total
}

func (f *offsetTrackingFS) walSyncCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	count := 0
	for name, at := range f.syncsAt {
		if filepath.Ext(name) == ".log" {
			count += len(at)
		}
	}

	return count
}

type offsetTrackingFile struct {
	vfs.File
	fs   *offsetTrackingFS
	name string
}

func (f *offsetTrackingFile) Write(p []byte) (int, error) {
	n, err := f.File.Write(p)
	f.fs.note(f.name, int64(n))

	return n, err
}

func (f *offsetTrackingFile) Sync() error {
	f.fs.noteSync(f.name)

	return f.File.Sync()
}

func (f *offsetTrackingFile) SyncData() error {
	f.fs.noteSync(f.name)

	return f.File.SyncData()
}

// The writer commits a commitment batch unsynced and its callback then appends an
// empty synced log record, DB.LogData(nil, pebble.Sync). Pebble documents that
// record as flushing and syncing every write committed before it (checkpoint.go,
// WithFlushedWAL). This is that contract measured the same way as the synced
// commit below: the fsync lands past the unsynced commit.
func TestAnEmptySyncedLogRecordFsyncsPastTheUnsyncedCommit(t *testing.T) {
	tracking := newOffsetTrackingFS()
	db, err := pebble.Open(t.TempDir(), &pebble.Options{FS: tracking})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})

	batch := db.NewIndexedBatch()
	if err = batch.Set([]byte("commitment"), make([]byte, measureWireBytes), nil); err != nil {
		t.Fatal(err)
	}
	if err = batch.Commit(pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	if err = batch.Close(); err != nil {
		t.Fatal(err)
	}

	syncsBefore := tracking.walSyncCount()
	if err = db.LogData(nil, pebble.Sync); err != nil {
		t.Fatal(err)
	}
	if tracking.walSyncCount() <= syncsBefore {
		t.Fatal("the empty synced log record did not fsync the write-ahead log at all")
	}
	if synced := tracking.walSyncedBytes(); synced < int64(measureWireBytes) {
		t.Fatalf(
			"the log has %d fsynced bytes after the empty synced record, less than the %d-byte "+
				"commit written before it: that record does NOT make the unsynced commit durable",
			synced,
			measureWireBytes,
		)
	}
}

// The accounting half of the property: the commitment's fsync of the write-ahead
// log happens at an offset PAST the unsynced payload, so the one fsync it pays for
// is what makes the payload durable.
func TestTheSyncedCommitsFsyncCoversTheUnsyncedPayload(t *testing.T) {
	tracking := newOffsetTrackingFS()
	db, err := pebble.Open(t.TempDir(), &pebble.Options{FS: tracking})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})

	payload := func() {
		batch := db.NewIndexedBatch()
		if err := batch.Set([]byte("payload"), make([]byte, measureWireBytes), nil); err != nil {
			t.Fatal(err)
		}
		if err := batch.Commit(pebble.NoSync); err != nil {
			t.Fatal(err)
		}
		if err := batch.Close(); err != nil {
			t.Fatal(err)
		}
	}
	commitment := func() {
		batch := db.NewIndexedBatch()
		if err := batch.Set([]byte("commitment"), []byte{1}, nil); err != nil {
			t.Fatal(err)
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			t.Fatal(err)
		}
		if err := batch.Close(); err != nil {
			t.Fatal(err)
		}
	}

	payload()
	syncsBefore := tracking.walSyncCount()
	syncedBefore := tracking.walSyncedBytes()
	commitment()
	if tracking.walSyncCount() <= syncsBefore {
		t.Fatal("the synced commit did not fsync the write-ahead log at all")
	}
	// The bytes an fsync has covered now include the payload written before it. The
	// unsynced commit did not pay for that; the commitment did, and it would have
	// paid for its own bytes anyway.
	synced := tracking.walSyncedBytes()
	if synced < int64(measureWireBytes) {
		t.Fatalf(
			"the log has %d fsynced bytes after the commitment, less than the %d-byte payload "+
				"written before it (%d before): the unsynced payload is NOT made durable by the "+
				"next synced commit",
			synced,
			measureWireBytes,
			syncedBefore,
		)
	}
}
