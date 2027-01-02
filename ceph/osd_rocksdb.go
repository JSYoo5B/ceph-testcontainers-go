package ceph

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	rocksDBOption      = "bluestore_rocksdb_options"
	rocksDBAnnexOption = "bluestore_rocksdb_options_annex"

	// quincyAnnex is the fixture's default annex for the releases of isQuincy.
	quincyAnnex = "write_buffer_size=16777216"
)

// isQuincy reports a version from 17.2.0 to 17.2.8. A later Quincy patch and a
// version with a suffix do not count.
func isQuincy(version string) bool {
	patch, ok := strings.CutPrefix(version, "17.2.")
	return ok && len(patch) == 1 && patch[0] >= '0' && patch[0] <= '8'
}

// rocksDBEntries returns the RocksDB options that one section of the caller's
// configuration sets.
func rocksDBEntries(section userConfigSection) []userConfigEntry {
	var entries []userConfigEntry
	for _, entry := range section.entries {
		if entry.key == rocksDBOption || entry.key == rocksDBAnnexOption {
			entries = append(entries, entry)
		}
	}
	return entries
}

// osdRocksDB returns the caller's RocksDB options that apply to osd.id, with
// the native precedence of global, osd and osd.id. The offline tool needs no
// other cluster configuration.
func (o options) osdRocksDB(id int) []userConfigEntry {
	values := make(map[string]string)
	for _, name := range []string{"global", "osd", "osd." + strconv.Itoa(id)} {
		for _, section := range o.userConfig {
			if section.name != name {
				continue
			}
			for _, entry := range rocksDBEntries(section) {
				values[entry.key] = entry.value
			}
		}
	}
	var entries []userConfigEntry
	for _, key := range []string{rocksDBOption, rocksDBAnnexOption} {
		if value, ok := values[key]; ok {
			entries = append(entries, userConfigEntry{key: key, value: value})
		}
	}
	return entries
}

// offlineRocksDB returns the ceph.conf that an offline tool needs to open the
// store of osd.id with the RocksDB options of its daemon. It is nil when the
// tool needs none.
func (o options) offlineRocksDB(id int, version string) []byte {
	if o.objectStore() != OSDBlueStore || !isQuincy(version) {
		return nil
	}
	entries := o.osdRocksDB(id)
	if len(entries) == 0 {
		entries = []userConfigEntry{{key: rocksDBAnnexOption, value: quincyAnnex}}
	}
	return renderUserConfig([]userConfigSection{{name: "global", entries: entries}})
}

// checkOSDFileCapacity refuses a block file that is too small for the native
// startup benchmark of 17.2.8.
//
// With the fixture annex, native mClock calibration exhausted a 426 MiB
// file and completed at 427 MiB. The probe used whole MiB. It does not
// predict capacity under caller tuning or a different OSD binary.
func (o options) checkOSDFileCapacity(image, version string) error {
	if version != "17.2.8" || image != o.essentialImage || o.objectStore() != OSDBlueStore || o.osdStorageSet&osdStorageBlockSize == 0 || o.osdBenchmark != OSDBenchmarkNative || o.blockSize > 426<<20 {
		return nil
	}
	// The numeric ID is assigned only after admission. An instance-specific
	// override can therefore put the OSD outside the measured configuration.
	for _, section := range o.userConfig {
		applies := section.name == "global" || section.name == "osd" || strings.HasPrefix(section.name, "osd.")
		if applies && len(rocksDBEntries(section)) > 0 {
			return nil
		}
	}
	return &OperationError{Kind: ErrUnsupported, Op: "prepare OSD", Target: "BlueStore block file", Version: version, Capability: fmt.Sprintf("native mClock startup benchmark on %d bytes (426 MiB failed, 427 MiB started)", o.blockSize)}
}
