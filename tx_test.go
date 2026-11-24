package edb

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestTx_MemoCachesValueAndError(t *testing.T) {
	db := setup(t, basicSchema)

	db.Read(TxMetadata{}, func(tx *Tx) {
		calls := 0
		v, err := tx.Memo("k", func() (any, error) {
			calls++
			return 42, nil
		})
		if err != nil || v.(int) != 42 || calls != 1 {
			t.Fatalf("Memo #1 = (%v, %v), calls=%d; wanted (42, nil), calls=1", v, err, calls)
		}
		v, err = tx.Memo("k", func() (any, error) {
			calls++
			return 777, nil
		})
		if err != nil || v.(int) != 42 || calls != 1 {
			t.Fatalf("Memo #2 = (%v, %v), calls=%d; wanted (42, nil), calls=1", v, err, calls)
		}

		calls = 0
		wantErr := errors.New("boom")
		v, err = tx.Memo("e", func() (any, error) {
			calls++
			return nil, wantErr
		})
		if err == nil || v != nil || calls != 1 {
			t.Fatalf("Memo err #1 = (%v, %v), calls=%d; wanted (nil, err), calls=1", v, err, calls)
		}
		v, err = tx.Memo("e", func() (any, error) {
			calls++
			return 1, nil
		})
		if err == nil || v != nil || calls != 1 {
			t.Fatalf("Memo err #2 = (%v, %v), calls=%d; wanted (nil, err), calls=1", v, err, calls)
		}
	})

	db.Read(TxMetadata{}, func(tx *Tx) {
		calls := 0
		v, err := Memo[int](tx, "typed", func() (int, error) {
			calls++
			return 7, nil
		})
		if err != nil || v != 7 || calls != 1 {
			t.Fatalf("Memo[int] #1 = (%v, %v), calls=%d; wanted (7, nil), calls=1", v, err, calls)
		}
		v, err = Memo[int](tx, "typed", func() (int, error) {
			calls++
			return 8, nil
		})
		if err != nil || v != 7 || calls != 1 {
			t.Fatalf("Memo[int] #2 = (%v, %v), calls=%d; wanted (7, nil), calls=1", v, err, calls)
		}
	})
}

func TestTx_BeginUpdateRollsBackOnClose(t *testing.T) {
	db := setup(t, basicSchema)

	key := x("aa")
	tx := db.BeginUpdate(TxMetadata{})
	tx.KVPutRaw(kubets, key, []byte{1})
	tx.Close() // rollback

	db.Read(TxMetadata{}, func(tx *Tx) {
		if got := tx.KVGetRaw(kubets, key); got != nil {
			t.Fatalf("KVGetRaw after rollback = %x, wanted nil", got)
		}
	})
}

func TestDBTx_CommitDespiteError(t *testing.T) {
	db := setup(t, basicSchema)

	key1 := x("01")
	err := db.Tx(TxMetadata{}, true, func(tx *Tx) error {
		tx.KVPutRaw(kubets, key1, []byte{1})
		return errors.New("boom")
	})
	if err == nil {
		t.Fatalf("db.Tx err = nil, wanted error")
	}
	db.Read(TxMetadata{}, func(tx *Tx) {
		if got := tx.KVGetRaw(kubets, key1); got != nil {
			t.Fatalf("KVGetRaw after failed Tx = %x, wanted nil", got)
		}
	})

	key2 := x("02")
	err = db.Tx(TxMetadata{}, true, func(tx *Tx) error {
		tx.KVPutRaw(kubets, key2, []byte{2})
		tx.CommitDespiteError()
		return errors.New("boom")
	})
	if err == nil {
		t.Fatalf("db.Tx err = nil, wanted error")
	}
	db.Read(TxMetadata{}, func(tx *Tx) {
		if got := tx.KVGetRaw(kubets, key2); got == nil || len(got) != 1 || got[0] != 2 {
			t.Fatalf("KVGetRaw after CommitDespiteError = %x, wanted 02", got)
		}
	})
}

func TestDBTx_PanicBecomesError(t *testing.T) {
	db := setup(t, basicSchema)

	err := db.Tx(TxMetadata{}, true, func(tx *Tx) error {
		panic("boom")
	})
	if err == nil {
		t.Fatalf("db.Tx err = nil, wanted error")
	}
	if !strings.Contains(err.Error(), "panic: boom") {
		t.Fatalf("db.Tx err = %q, wanted it to include %q", err.Error(), "panic: boom")
	}
}

func TestTx_BoltTx(t *testing.T) {
	db := setup(t, basicSchema)
	db.Read(TxMetadata{}, func(tx *Tx) {
		btx := tx.BoltTx()
		if testing.Short() {
			if btx != nil {
				t.Fatalf("BoltTx() = %v, wanted nil in -short (in-memory backend)", btx)
			}
		} else {
			if btx == nil {
				t.Fatalf("BoltTx() = nil, wanted non-nil in non-short (Bolt backend)")
			}
		}
	})
}

func TestKVGetRawBorrowsBytes(t *testing.T) {
	db := setup(t, basicSchema)
	key := []byte("borrowed")
	want := bytes.Repeat([]byte{19}, 4096)
	db.Write(TxMetadata{}, func(tx *Tx) { tx.KVPutRaw(kubets, key, want) })
	check := func(tx *Tx) {
		got := tx.KVGetRaw(kubets, key)
		if !bytes.Equal(got, want) {
			t.Fatal("wrong stored value")
		}
		view := tx.KVGetRawView(kubets, key)
		if &got[0] != &view[0] || cap(got) != len(got) {
			t.Fatal("expected a bounded view of the stored value")
		}
	}
	db.Read(TxMetadata{}, check)
	db.Write(TxMetadata{}, check)
}

func TestWriteTxCommitOutcome(t *testing.T) {
	db := setup(t, basicSchema)
	rejected := errors.New("rejected")
	for _, tc := range []struct {
		name                            string
		write, fail, despite, committed bool
	}{
		{"commit", true, false, false, true},
		{"rollback", true, true, false, false},
		{"commit_despite_error", true, true, true, true},
		{"rejected_before_write", false, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := []byte(tc.name)
			committed, err := db.WriteTx(TxMetadata{}, func(tx *Tx) error {
				if tc.write {
					tx.KVPutRaw(kubets, key, []byte{1})
				}
				if tc.despite {
					tx.CommitDespiteError()
				}
				if tc.fail {
					return rejected
				}
				return nil
			})
			if errors.Is(err, rejected) != tc.fail || committed != tc.committed {
				t.Fatalf("committed=%v, err=%v", committed, err)
			}
			db.Read(TxMetadata{}, func(tx *Tx) {
				if present := tx.KVGetRaw(kubets, key) != nil; present != (tc.write && tc.committed) {
					t.Fatalf("stored=%v, committed=%v", present, committed)
				}
			})
		})
	}
}
