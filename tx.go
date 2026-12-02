package edb

import (
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync/atomic"
	"time"

	"go.etcd.io/bbolt"
)

var (
	ReaderCount atomic.Int64
	WriterCount atomic.Int64
)

type Txish interface {
	DBTx() *Tx
}

type Tx struct {
	db          *DB
	stx         storageTx
	btx         *bbolt.Tx
	managed     bool
	closed      bool
	startTime   time.Time
	stack       []byte
	verbosity   int
	logger      *slog.Logger
	metadata    TxMetadata
	observation transactionObservation

	written          bool
	commitDespiteErr bool
	reindexing       bool

	recordLookups map[*TableDef]storageCursor
	memo          map[string]any

	indexKeyBufs        []*byteBuffer
	indexKeyBufBytes    int
	valueBufs           []*byteBuffer
	indexValueBufs      []*byteBuffer
	indexKeyBufsOwner   *byteBufferList
	valueBufsOwner      *byteBufferList
	indexValueBufsOwner *byteBufferList

	changeHandler func(tx *Tx, chg *Change)
	changeOptions map[*TableDef]ChangeFlags

	replicationAdmissionDone func()
	replication              *replicationAttempt
	internalWrite            bool
	rawWrites                bool
	mutationFailed           bool
	localWriteRejected       bool
}

func (db *DB) newTx(metadata TxMetadata, stx storageTx, managed bool, memo map[string]any, stack []byte) (tx *Tx) {
	if !managed {
		defer func() {
			if tx == nil {
				_ = stx.Rollback()
			}
		}()
	}
	if db.IsClosed() && (db.replication == nil || !stx.Writable()) {
		panic("database closed")
	}
	db.lastSize.Store(stx.Size())
	if stx.Writable() {
		metadata = metadata.withDefaults()
		WriterCount.Add(1)
	} else {
		ReaderCount.Add(1)
	}
	if debugTrackTxns && db.captureTxStack && stack == nil {
		stack = debug.Stack()
	}
	var btx *bbolt.Tx
	if p, ok := stx.(interface{ BoltTx() *bbolt.Tx }); ok {
		btx = p.BoltTx()
	}
	tx = &Tx{
		metadata:  metadata,
		db:        db,
		stx:       stx,
		btx:       btx,
		managed:   managed,
		memo:      memo,
		startTime: time.Now(),
		stack:     stack,
		logger:    slog.Default(),
	}
	if db.verbose {
		tx.verbosity = 1
	}
	if debugTrackTxns {
		db.addTx(tx)
	}
	tx.attachReplication()
	return tx
}

// DBTx implements Txish
func (tx *Tx) DBTx() *Tx {
	return tx
}

func (tx *Tx) DB() *DB {
	if tx.closed {
		panic("tx is closed")
	}
	return tx.db
}

func (tx *Tx) Metadata() TxMetadata {
	return tx.metadata
}

func (tx *Tx) StartTime() time.Time {
	return tx.startTime
}

func (tx *Tx) SetLogger(logger *slog.Logger) {
	tx.logger = logger
}

func (tx *Tx) isVerboseLoggingEnabled() bool {
	return tx.verbosity > 0
}

func (tx *Tx) BeginVerbose() {
	tx.verbosity++
}
func (tx *Tx) EndVerbose() {
	tx.verbosity--
}

func (tx *Tx) Schema() *Schema {
	if tx == nil {
		panic("tx is nil")
	}
	if tx.closed {
		panic("tx is closed")
	}
	if tx.db == nil {
		panic("db is nil??")
	}
	return tx.db.schema
}

// OnChange installs a transaction-local handler. Notifications run after each
// mutation, before commit (which may still roll back). No-op writes do not notify.
// Request old/new records or independently decoded Go structs explicitly; deletes
// have only an old value. Record notifications require KVO record access. The options
// map must not be modified while installed.
func (tx *Tx) OnChange(opts map[*TableDef]ChangeFlags, f func(tx *Tx, chg *Change)) {
	if f != nil {
		for tbl, flags := range opts {
			if flags.Contains(ChangeFlagNotify) && flags.ContainsAny(ChangeFlagIncludeOldGoStruct|ChangeFlagIncludeNewGoStruct) && tbl != nil && tbl.rowType == nil {
				panic(fmt.Errorf("%s has no Go row type", tbl.name))
			}
			if flags.Contains(ChangeFlagNotify) && flags.ContainsAny(ChangeFlagIncludeNewRecord|ChangeFlagIncludeOldRecord) && (tbl == nil || !tbl.supportsRecords()) {
				panic(ErrNoRecordBinding)
			}
		}
	}
	tx.changeOptions = opts
	tx.changeHandler = f
}

// Tx currently implements Check-Mutate phases for writable transactions:
//
// Phase 1, Check: before any modifications are made. Runs inside bdb.Batch.
// Returning an error won't cause the entire batch to fail.
//
// Phase 2, Mutate: from the first mutation. Runs inside bdb.Batch.
// The entire transaction will be retried in case of error.
//
// TODO: split Mutate phase into Mutate and Post-Mutate phases:
//
// Phase 1, Check (initial phase): inside bdb.Batch, error does not fail batch.
//
// Phase 2, Mutate (initiated by any mutation call): inside bdb.Batch,
// error fails batch.
//
// Phase 3, Read (initiated by explicit call like Commit): mutations committed,
// outside bdb.Batch, a new read-only tx is opened on demand.
//
// Check-Mutate-Read would allow to avoid holding the batch during rendering.
//
// A read-only transaction would be a natural extension of Check-Mutate-Read
// with Check and Mutate phases skipped.
func (db *DB) Tx(metadata TxMetadata, writable bool, f func(tx *Tx) error) error {
	_, err := db.transact(metadata, writable, f)
	return err
}

// WriteTx runs a managed write transaction and reports whether its final
// attempt committed. The callback may be replayed. It must not commit or
// close tx itself. The callback error and the storage outcome are separate:
// a check that returns an error before writing can commit an empty attempt,
// and CommitDespiteError can commit writes while returning the callback error.
func (db *DB) WriteTx(metadata TxMetadata, f func(tx *Tx) error) (committed bool, err error) {
	return db.transact(metadata, true, f)
}

func (db *DB) transact(metadata TxMetadata, writable bool, f func(tx *Tx) error) (bool, error) {
	observation := db.startObservation(metadata, writable)
	defer observation.finish()
	if db.IsClosed() {
		panic("database closed")
	}
	var managedTxs []*Tx
	defer func() {
		for _, tx := range managedTxs {
			tx.releaseReplication()
			tx.release()
		}
	}()
	if writable {
		done := db.admitReplicationWrite()
		defer done()
		if db.bdb == nil {
			stx, err := db.storage.BeginTx(true)
			if err != nil {
				return false, err
			}
			tx := db.newTx(metadata, stx, false, nil, nil)
			defer tx.Close()

			funcErr := safelyCall(f, tx)
			if mutationErr := tx.replicationError(); mutationErr != nil {
				if funcErr != nil {
					return false, funcErr
				}
				return false, mutationErr
			}
			if funcErr != nil && tx.written && !tx.commitDespiteErr {
				return false, funcErr
			}
			commitErr := tx.Commit()
			if commitErr != nil {
				return false, commitErr
			}
			return !tx.closed, funcErr
		}

		var funcErr error
		var memo map[string]any
		pending := true
		db.PendingWriterCount.Add(1)
		defer func() {
			if pending {
				db.PendingWriterCount.Add(-1)
			}
		}()
		var stack []byte
		if debugTrackTxns && db.captureTxStack {
			stack = debug.Stack()
		}
		var aborted []BatchObservation
		err := db.bdb.Batch(func(btx *bbolt.Tx) (attemptErr error) {
			if db.txObserveBatch != nil {
				count := db.batchCallbackEnter(btx)
				defer func() {
					if attemptErr != nil {
						aborted = append(aborted, BatchObservation{Outcome: BatchCallbackAborted, CallbacksRun: count})
					}
				}()
			}
			if db.replication != nil {
				defer func() {
					if attemptErr != nil {
						db.discardReplication(btx)
					}
				}()
			}
			if pending {
				pending = false
				db.PendingWriterCount.Add(-1)
			}

			if funcErr != nil {
				// don't retry failed transactions
				return funcErr
			}

			tx := db.newTx(metadata, &boltStorageTx{btx: btx}, true, memo, stack)
			if db.reuseTxBuffers || db.replication != nil {
				managedTxs = append(managedTxs, tx)
			}
			defer tx.Close()
			funcErr = safelyCall(f, tx)
			memo = tx.memo
			if mutationErr := tx.replicationError(); mutationErr != nil {
				if tx.replication != nil || funcErr == nil {
					funcErr = mutationErr
				}
				return funcErr
			}
			if funcErr != nil && (!tx.written || tx.commitDespiteErr) {
				return nil
			} else {
				return funcErr
			}
		})
		for _, event := range aborted {
			db.batchObserve(event)
		}

		if err != nil {
			return false, err
		}
		return true, funcErr
	} else {
		if db.bdb == nil {
			stx, err := db.storage.BeginTx(false)
			if err != nil {
				return false, err
			}
			tx := db.newTx(metadata, stx, false, nil, nil)
			defer tx.Close()
			return false, f(tx)
		}

		return false, db.bdb.View(func(btx *bbolt.Tx) error {
			tx := db.newTx(metadata, &boltStorageTx{btx: btx}, true, nil, nil)
			if db.reuseTxBuffers {
				managedTxs = append(managedTxs, tx)
			}
			defer tx.Close()
			return f(tx)
		})
	}
}

type panicked struct {
	reason any
	stack  string
}

func (p panicked) Error() string {
	return fmt.Sprintf("panic: %v\n\n%s", p.reason, p.stack)
}

func safelyCall(fn func(*Tx) error, tx *Tx) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = panicked{p, string(debug.Stack())}
		}
	}()
	return fn(tx)
}

func (db *DB) BeginRead(metadata TxMetadata) (tx *Tx) {
	observation := db.startObservation(metadata, false)
	defer func() {
		if tx == nil {
			observation.finish()
		}
	}()
	if db.IsClosed() {
		panic("database closed")
	}
	stx, err := db.storage.BeginTx(false)
	if err != nil {
		panic(fmt.Errorf("failed to start reading: %w", err))
	}
	tx = db.newTx(metadata, stx, false, nil, nil)
	tx.observation = observation
	return tx
}

func (db *DB) Read(metadata TxMetadata, f func(tx *Tx)) {
	tx := db.BeginRead(metadata)
	defer tx.Close()
	f(tx)
}
func (db *DB) ReadErr(metadata TxMetadata, f func(tx *Tx) error) error {
	tx := db.BeginRead(metadata)
	defer tx.Close()
	return f(tx)
}

func (db *DB) Write(metadata TxMetadata, f func(tx *Tx)) {
	observation := db.startObservation(metadata, true)
	defer observation.finish()
	tx := db.beginUpdate(metadata)
	defer tx.Close()
	f(tx)
	err := tx.Commit()
	if err != nil {
		panic(fmt.Errorf("commit: %w", err))
	}
}

func (db *DB) BeginUpdate(metadata TxMetadata) (tx *Tx) {
	observation := db.startObservation(metadata, true)
	defer func() {
		if tx == nil {
			observation.finish()
		}
	}()
	tx = db.beginUpdate(metadata)
	tx.observation = observation
	return tx
}

func (db *DB) beginUpdate(metadata TxMetadata) *Tx {
	if db.IsClosed() {
		panic("database closed")
	}
	done := db.admitReplicationWrite()
	stx, err := db.storage.BeginTx(true)
	if err != nil {
		done()
		panic(fmt.Errorf("db.BeginTx(true) failed: %w", err))
	}
	tx := db.newTx(metadata, stx, false, nil, nil)
	tx.replicationAdmissionDone = done
	return tx
}

func (tx *Tx) IsWritable() bool {
	return tx.stx.Writable()
}

func (tx *Tx) CommitDespiteError() {
	tx.commitDespiteErr = true
}

func (tx *Tx) markWritten() {
	if err := tx.replicationError(); err != nil {
		panic(err)
	}
	tx.written = true
}

func (tx *Tx) prepareToRead() {
	if tx.stx == nil {
		return
	}
}

func (tx *Tx) addValueBuf(buf *byteBuffer) {
	if !tx.db.reuseTxBuffers {
		return
	}
	if tx.valueBufs == nil {
		tx.valueBufsOwner = acquireByteBufferList()
		tx.valueBufs = tx.valueBufsOwner.data
	}
	tx.valueBufs = append(tx.valueBufs, buf)
}

func (tx *Tx) addIndexValueBuf(buf *byteBuffer) {
	if !tx.db.reuseTxBuffers {
		return
	}
	if tx.indexValueBufs == nil {
		tx.indexValueBufsOwner = acquireByteBufferList()
		tx.indexValueBufs = tx.indexValueBufsOwner.data
	}
	tx.indexValueBufs = append(tx.indexValueBufs, buf)
}
func (tx *Tx) addIndexKeyBuf(buf *byteBuffer) {
	if !tx.db.reuseTxBuffers || cap(buf.data) > keyBufferCapacityLimit || cap(buf.data) > txIndexKeyBufferBytesLimit-tx.indexKeyBufBytes {
		return
	}
	tx.indexKeyBufBytes += cap(buf.data)
	if tx.indexKeyBufs == nil {
		tx.indexKeyBufsOwner = acquireByteBufferList()
		tx.indexKeyBufs = tx.indexKeyBufsOwner.data
	}
	tx.indexKeyBufs = append(tx.indexKeyBufs, buf)
}

func (tx *Tx) Close() {
	if tx.closed {
		return
	}
	defer tx.observation.finish()
	tx.closed = true
	if debugTrackTxns {
		tx.db.removeTx(tx)
	}
	if tx.stx.Writable() {
		WriterCount.Add(-1)
		tx.db.WriteCount.Add(1)
	} else {
		ReaderCount.Add(-1)
		tx.db.ReadCount.Add(1)
	}
	if !tx.managed {
		err := tx.stx.Rollback()
		ensure(err)
		tx.releaseReplication()
		tx.release()
		if tx.replicationAdmissionDone != nil {
			tx.replicationAdmissionDone()
			tx.replicationAdmissionDone = nil
		}
	}
}

func (tx *Tx) release() {
	if !tx.db.reuseTxBuffers {
		return
	}
	if tx.valueBufs != nil {
		for _, buf := range tx.valueBufs {
			releaseValueBuffer(buf)
		}
		tx.valueBufsOwner.data = tx.valueBufs
		releaseByteBufferList(tx.valueBufsOwner)
		tx.valueBufs = nil
		tx.valueBufsOwner = nil
	}
	if tx.indexValueBufs != nil {
		for _, buf := range tx.indexValueBufs {
			releaseIndexValueBuffer(buf)
		}
		tx.indexValueBufsOwner.data = tx.indexValueBufs
		releaseByteBufferList(tx.indexValueBufsOwner)
		tx.indexValueBufs = nil
		tx.indexValueBufsOwner = nil
	}
	if tx.indexKeyBufs != nil {
		for _, buf := range tx.indexKeyBufs {
			releaseKeyBuffer(buf)
		}
		tx.indexKeyBufsOwner.data = tx.indexKeyBufs
		releaseByteBufferList(tx.indexKeyBufsOwner)
		tx.indexKeyBufs = nil
		tx.indexKeyBufsOwner = nil
		tx.indexKeyBufBytes = 0
	}
}

func (tx *Tx) Commit() error {
	if err := tx.replicationError(); err != nil {
		return err
	}
	err := tx.stx.Commit()
	tx.observation.finish()
	return err
}

// BoltTx returns the underlying Bolt transaction if this DB uses Bolt, otherwise nil.
func (tx *Tx) BoltTx() *bbolt.Tx {
	return tx.btx
}

func (tx *Tx) GetMemo(key string) (any, bool) {
	v, found := tx.memo[key]
	return v, found
}

func (tx *Tx) Memo(key string, f func() (any, error)) (any, error) {
	v, found := tx.memo[key]
	if found {
		if e, ok := v.(error); ok {
			return nil, e
		}
		return v, nil
	}

	if tx.memo == nil {
		tx.memo = make(map[string]any)
	}

	v, err := f()
	if err != nil {
		tx.memo[key] = err
	} else {
		tx.memo[key] = v
	}
	return v, err
}

func Memo[T any](txish Txish, key string, f func() (T, error)) (T, error) {
	tx := txish.DBTx()
	v, err := tx.Memo(key, func() (any, error) {
		return f()
	})
	if v == nil {
		var zero T
		return zero, err
	}
	return v.(T), err
}
