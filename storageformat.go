package edb

// StorageFormat names payload encodings, not row-envelope versions. Fast1 and
// MsgPack remain supported; new tables default to Compact2 and also support Fast2.
type StorageFormat uint8

const (
	MsgPack StorageFormat = iota
	Fast1
	Fast2
	Compact2
	JSON
)

func (f StorageFormat) String() string {
	switch f {
	case MsgPack:
		return "MsgPack"
	case Fast1:
		return "Fast1"
	case Fast2:
		return "Fast2"
	case Compact2:
		return "Compact2"
	case JSON:
		return "JSON"
	default:
		return "unknown"
	}
}
