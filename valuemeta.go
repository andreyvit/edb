package edb

type ValueMeta struct {
	SchemaVer uint64
	ModCount  uint64
}

func (vm ValueMeta) Exists() bool {
	return vm.ModCount != 0
}
func (vm ValueMeta) IsMissing() bool {
	return vm.ModCount == 0
}
func (vm ValueMeta) IsModified(oldMeta ValueMeta) bool {
	return vm.ModCount > oldMeta.ModCount
}
