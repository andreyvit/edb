package edb

import (
	"reflect"
)

func Reload[Row any](txh Txish, row *Row) *Row {
	tx := txh.DBTx()
	tbl := tx.Schema().TableByRow((*Row)(nil))
	rowVal := reflect.ValueOf(row)
	keyVal := tbl.RowKeyVal(rowVal)
	newRowVal, _, err := tx.getRowValByKeyVal(tbl, keyVal, true)
	if err != nil {
		panic(err)
	}
	if !newRowVal.IsValid() {
		return nil
	}
	return newRowVal.Interface().(*Row)
}

func Get[Row any](txh Txish, key any) *Row {
	tx := txh.DBTx()
	tbl := tx.Schema().TableByRow((*Row)(nil))
	row, _ := tx.Get(tbl, key)
	if row == nil {
		return nil
	}
	return row.(*Row)
}

func GetByKeyRaw[Row any](txh Txish, keyRaw []byte) *Row {
	tx := txh.DBTx()
	tbl := tx.Schema().TableByRow((*Row)(nil))
	row, _ := tx.GetByKeyRaw(tbl, keyRaw)
	if row == nil {
		return nil
	}
	return row.(*Row)
}

func GetMeta[Row any](txh Txish, key any) ValueMeta {
	tx := txh.DBTx()
	tbl := tx.Schema().TableByRow((*Row)(nil))
	return tx.GetMeta(tbl, key)
}

func Exists[Row any](txh Txish, key any) bool {
	tx := txh.DBTx()
	tbl := tx.Schema().TableByRow((*Row)(nil))
	return tx.Exists(tbl, key)
}

func (tx *Tx) Get(tblArg AnyTable, key any) (any, ValueMeta) {
	tbl := tblArg.TableDef()

	return tx.GetByKeyVal(tbl, reflect.ValueOf(key))
}

func (tx *Tx) TryGet(tblArg AnyTable, key any) (any, ValueMeta, error) {
	tbl := tblArg.TableDef()

	return tx.TryGetByKeyVal(tbl, reflect.ValueOf(key))
}

func (tx *Tx) GetByKeyVal(tblArg AnyTable, keyVal reflect.Value) (any, ValueMeta) {
	tbl := tblArg.TableDef()

	if tbl == nil {
		panic("tbl == nil")
	}
	rowVal, rowMeta, err := tx.getRowValByKeyVal(tbl, keyVal, true)
	if err != nil {
		panic(err)
	}
	if !rowVal.IsValid() {
		return nil, ValueMeta{}
	}
	return rowVal.Interface(), rowMeta
}

func (tx *Tx) TryGetByKeyVal(tblArg AnyTable, keyVal reflect.Value) (any, ValueMeta, error) {
	tbl := tblArg.TableDef()

	if tbl == nil {
		panic("tbl == nil")
	}
	rowVal, rowMeta, err := tx.getRowValByKeyVal(tbl, keyVal, true)
	if err != nil {
		return nil, rowMeta, err
	}
	if !rowVal.IsValid() {
		return nil, ValueMeta{}, nil
	}
	return rowVal.Interface(), rowMeta, nil
}

func (tx *Tx) GetByKeyRaw(tblArg AnyTable, keyRaw []byte) (any, ValueMeta) {
	tbl := tblArg.TableDef()

	if tbl == nil {
		panic("tbl == nil")
	}
	rowVal, rowMeta, err := tx.getRowValByKeyRaw(tbl, keyRaw, true, hexBytes(keyRaw))
	if err != nil {
		panic(err)
	}
	if !rowVal.IsValid() {
		return nil, ValueMeta{}
	}
	return rowVal.Interface(), rowMeta
}

func (tx *Tx) GetMeta(tblArg AnyTable, key any) ValueMeta {
	tbl := tblArg.TableDef()

	return tx.GetMetaByKeyVal(tbl, reflect.ValueOf(key))
}

// TryGetMeta reads the stored row header. Missing rows return zero metadata.
func (tx *Tx) TryGetMeta(tblArg AnyTable, key any) (ValueMeta, error) {
	tbl := tblArg.TableDef()
	keyVal := tbl.ensureCorrectKeyType(reflect.ValueOf(key))
	keyBuf := acquireKeyBuffer()
	keyRaw := tbl.encodeKeyVal(keyBuf.data, keyVal, true)
	keyBuf.data = keyRaw[:0]
	defer releaseKeyBuffer(keyBuf)
	raw := tx.getRawByRawKey(tbl, keyRaw)
	if raw == nil {
		return ValueMeta{}, nil
	}
	return tryDecodeTableMeta(tbl, keyRaw, raw)
}

func (tx *Tx) GetMetaByKeyVal(tblArg AnyTable, keyVal reflect.Value) ValueMeta {
	tbl := tblArg.TableDef()

	_, rowMeta, err := tx.getRowValByKeyVal(tbl, keyVal, false)
	if err != nil {
		panic(err)
	}
	return rowMeta
}

func (tx *Tx) Exists(tblArg AnyTable, key any) bool {
	tbl := tblArg.TableDef()

	return tx.existsByKeyVal(tbl, reflect.ValueOf(key))
}

func (tx *Tx) getRowValByKeyVal(tbl *TableDef, keyVal reflect.Value, includeRow bool) (reflect.Value, ValueMeta, error) {
	keyVal = tbl.ensureCorrectKeyType(keyVal)
	keyBuf := acquireKeyBuffer()
	keyRaw := tbl.encodeKeyVal(keyBuf.data, keyVal, true)
	keyBuf.data = keyRaw[:0]
	defer releaseKeyBuffer(keyBuf)
	return tx.getRowValByKeyRaw(tbl, keyRaw, includeRow, keyVal.Interface())
}

func (tx *Tx) getRowValByKeyRaw(tbl *TableDef, keyRaw []byte, includeRow bool, keyValueForLogging any) (reflect.Value, ValueMeta, error) {
	val, valMeta, err := tx.getRowValByRawKey(tbl, keyRaw, includeRow)
	if tx.db.verbose {
		if includeRow {
			if val.IsValid() {
				tx.db.logf("db: GET %s/%v => %v", tbl.name, keyValueForLogging, loggableRowVal(tbl, val))
			} else {
				tx.db.logf("db: GET.NOTFOUND %s/%v", tbl.name, keyValueForLogging)
			}
		} else {
			if val.IsValid() {
				tx.db.logf("db: META %s/%v => %v", tbl.name, keyValueForLogging, loggableRowVal(tbl, val))
			} else {
				tx.db.logf("db: META.NOTFOUND %s/%v", tbl.name, keyValueForLogging)
			}
		}
	}
	return val, valMeta, err
}

func (tx *Tx) existsByKeyVal(tbl *TableDef, keyVal reflect.Value) bool {
	keyVal = tbl.ensureCorrectKeyType(keyVal)
	keyBuf := acquireKeyBuffer()
	keyRaw := tbl.encodeKeyVal(keyBuf.data, keyVal, true)
	keyBuf.data = keyRaw[:0]
	defer releaseKeyBuffer(keyBuf)
	found := (tx.getRawByRawKey(tbl, keyRaw) != nil)
	if tx.db.verbose {
		tx.db.logf("db: EXISTS.%s %s/%v", map[bool]string{false: "NO", true: "YES"}[found], tbl.name, keyVal.Interface())
	}
	return found
}

func (tx *Tx) ExistsByKeyRaw(tblArg AnyTable, keyRaw []byte) bool {
	tbl := tblArg.TableDef()

	found := (tx.getRawByRawKey(tbl, keyRaw) != nil)
	if tx.db.verbose {
		tx.db.logf("db: EXISTS.%s %s/%x", map[bool]string{false: "NO", true: "YES"}[found], tbl.name, keyRaw)
	}
	return found
}

func (tx *Tx) getRowValByRawKey(tbl *TableDef, keyRaw []byte, includeRow bool) (reflect.Value, ValueMeta, error) {
	valueRaw := tx.getRawByRawKey(tbl, keyRaw)
	if valueRaw == nil {
		return reflect.Value{}, ValueMeta{}, nil
	}

	if includeRow {
		return decodeTableRow(tbl, keyRaw, valueRaw, tx, false)
	} else {
		var vle value
		decodeTableValue(&vle, tbl, keyRaw, valueRaw, false)
		return reflect.Value{}, vle.ValueMeta(), nil
	}
}

func (tx *Tx) getRawByRawKey(tbl *TableDef, keyRaw []byte) []byte {
	dataBuck := nonNil(tx.stx.Bucket(tbl.name, dataBucketName))
	return dataBuck.Get(keyRaw)
}
