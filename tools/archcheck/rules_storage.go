package main

var storageComponents = map[string]Component{
	"storage/statemachine": {
		MayUse: []string{
			"storage/kv",
			"storage/stream",
			"storage/columnar",
			"storage/filepool",
			"format/colpart",
			"format/keyspace",
			"format/keyspace/bitmap",
			"format/keyspace/streamkey",
			"format/keyspace/tablekey",
			"format/logentry",
		},
	},
	"storage/filepool": {},
	"storage/kv": {
		MayUse: []string{
			"storage/filepool",
			"storage/kv/internal/base",
			"storage/kv/internal/engine",
			"storage/kv/internal/manifest",
			"storage/kv/internal/memtable",
		},
		MayTestUse: []string{
			"format/keyspace",
			"format/keyspace/bitmap",
			"format/keyspace/tablekey",
			"format/logentry",
			"journal/gate",
		},
	},
	"storage/kv/internal/base": {},
	"storage/kv/internal/block": {
		MayUse: []string{"storage/kv/internal/base"},
	},
	"storage/kv/internal/cache": {
		MayUse: []string{"storage/kv/internal/base"},
	},
	"storage/kv/internal/datafile": {
		MayUse: []string{
			"storage/internal/binaryfuse",
			"storage/kv/internal/base",
			"storage/kv/internal/block",
			"storage/kv/internal/cache",
			"storage/kv/internal/disk",
		},
	},
	"storage/kv/internal/disk": {
		MayUse: []string{"storage/internal/iogate"},
	},
	"storage/kv/internal/engine": {
		MayUse: []string{
			"storage/filepool",
			"storage/kv/internal/base",
			"storage/kv/internal/cache",
			"storage/kv/internal/datafile",
			"storage/kv/internal/disk",
			"storage/kv/internal/manifest",
			"storage/kv/internal/memtable",
			"storage/kv/internal/valuefile",
		},
		MayTestUse: []string{"storage/kv"},
	},
	"storage/kv/internal/manifest": {
		MayUse: []string{
			"storage/kv/internal/base",
			"storage/kv/internal/block",
			"storage/kv/internal/disk",
		},
	},
	"storage/kv/internal/memtable": {
		MayUse: []string{"storage/kv/internal/base"},
		MayTestUse: []string{
			"storage/kv/internal/block",
			"storage/kv/internal/cache",
			"storage/kv/internal/datafile",
			"storage/kv/internal/disk",
		},
	},
	"storage/kv/internal/valuefile": {
		MayUse: []string{
			"storage/kv/internal/base",
			"storage/kv/internal/block",
			"storage/kv/internal/disk",
		},
	},
	"storage/stream": {
		MayUse: []string{
			"storage/filepool",
			"storage/internal/iogate",
			"format/keyspace/bitmap",
			"format/logentry",
		},
	},
	"storage/columnar": {
		MayUse: []string{
			"storage/filepool",
			"format/colpart",
		},
	},
	"storage/internal/binaryfuse": {},
	"storage/internal/iogate":     {},
	"format/backupfmt": {
		MayUse: []string{"format/logentry", "format/shardmap"},
	},
	"format/colpart": {
		MayUse: []string{"format/keyspace", "format/keyspace/bitmap"},
	},
	"format/jobfmt": {
		MayUse: []string{"format/keyspace"},
	},
	"format/keyspace": {
		MayTestUse: []string{
			"format/keyspace/consumerkey",
			"format/keyspace/streamkey",
			"format/keyspace/tablekey",
		},
		MayUse: []string{
			"format/keyspace/internal/keyenc",
		},
	},
	"format/keyspace/bitmap": {},
	"format/keyspace/consumerkey": {
		MayUse: []string{
			"format/keyspace",
			"format/keyspace/internal/keyenc",
			"format/keyspace/streamkey",
		},
	},
	"format/keyspace/internal/keyenc": {},
	"format/keyspace/outboxkey": {
		MayUse: []string{
			"format/keyspace",
			"format/keyspace/internal/keyenc",
			"format/logentry",
		},
	},
	"format/keyspace/streamkey": {
		MayUse: []string{
			"format/keyspace",
			"format/keyspace/internal/keyenc",
		},
	},
	"format/keyspace/tablekey": {
		MayUse: []string{
			"format/keyspace",
			"format/keyspace/bitmap",
			"format/keyspace/internal/keyenc",
		},
	},
	"format/logentry": {
		MayTestUse: []string{"format/keyspace", "format/keyspace/tablekey"},
	},
	"format/shardmap": {
		MayUse: []string{"format/keyspace"},
	},
	"format/watermark": {
		MayUse: []string{"format/keyspace", "format/logentry"},
	},
}
