package main

var nodeComponents = map[string]Component{
	"node": {
		MayUse: []string{
			"backup",
			"delivery",
			"node/internal/atomicfile",
			"node/internal/catobserver",
			"node/internal/catsync",
			"node/internal/checkpointer",
			"node/internal/colbuild",
			"node/internal/consumerupkeep",
			"node/internal/dbid",
			"node/internal/diskmon",
			"node/internal/jwks",
			"node/internal/nodemetrics",
			"node/internal/refkv",
			"node/internal/shardcommit",
			"node/internal/streamupkeep",
			"node/internal/termclock",
			"node/internal/tokenuse",
			"node/internal/uptime",
			"outbox",
			"queryprocessor",
			"queryprocessor/access/codec",
			"queryprocessor/access/colproj",
			"queryprocessor/auth",
			"queryprocessor/authz",
			"queryprocessor/catalog",
			"queryprocessor/sql/sysview",
			"adjudicator",
			"journal",
			"journal/commitlog",
			"journal/mem",
			"storage/statemachine",
			"storage/kv",
			"storage/stream",
			"storage/columnar",
			"commitrequest",
			"process/halt",
			"format/colpart",
			"format/keyspace",
			"format/keyspace/bitmap",
			"format/keyspace/outboxkey",
			"format/keyspace/tablekey",
			"format/logentry",
			"format/shardmap",
			"queryprocessor/types/tenant",
		},
		MayTestUse: []string{
			"backup/objstore",
			"format/backupfmt",
			"format/keyspace/consumerkey",
			"format/keyspace/streamkey",
			"queryprocessor/auth/internalcap",
			"queryprocessor/sql/bind",
			"queryprocessor/sql/exec",
			"queryprocessor/sql/syntax",
			"queryprocessor/types",
		},
	},
	"node/internal/atomicfile": {},
	"node/internal/shardcommit": {
		MayUse: []string{
			"commitrequest",
			"format/logentry",
		},
	},
	"node/internal/catobserver": {
		MayUse: []string{
			"queryprocessor/authz",
		},
	},
	"node/internal/tokenuse": {
		MayUse: []string{
			"node/internal/atomicfile",
			"queryprocessor/authz",
		},
	},
	"node/internal/dbid": {
		MayUse: []string{
			"commitrequest",
			"format/keyspace",
			"format/logentry",
			"node/internal/shardcommit",
		},
	},
	"node/internal/termclock": {
		MayUse: []string{
			"adjudicator",
			"node/internal/atomicfile",
		},
	},
	"node/internal/uptime": {
		MayUse: []string{
			"format/logentry",
			"node/internal/atomicfile",
		},
	},
	"node/internal/catsync": {
		MayUse: []string{
			"commitrequest",
			"format/keyspace/streamkey",
			"format/keyspace/tablekey",
			"format/logentry",
			"node/internal/shardcommit",
			"queryprocessor",
			"queryprocessor/catalog",
			"storage/statemachine",
		},
		MayTestUse: []string{
			"queryprocessor/types",
			"storage/columnar",
			"storage/kv",
			"storage/stream",
		},
	},
	"node/internal/checkpointer": {
		MayUse: []string{
			"format/logentry",
			"storage/statemachine",
		},
		MayTestUse: []string{
			"storage/columnar",
			"storage/kv",
			"storage/stream",
		},
	},
	"node/internal/refkv": {
		MayUse: []string{
			"adjudicator",
			"commitrequest",
			"format/colpart",
			"format/keyspace",
			"format/keyspace/tablekey",
			"format/logentry",
			"queryprocessor",
			"queryprocessor/catalog",
			"storage/kv",
		},
	},
	"node/internal/colbuild": {
		MayUse: []string{
			"format/colpart",
			"node/internal/uptime",
			"queryprocessor/access/colproj",
			"queryprocessor/catalog",
			"storage/columnar",
			"storage/kv",
			"storage/statemachine",
		},
		MayTestUse: []string{
			"queryprocessor/access/codec",
			"queryprocessor/types",
		},
	},
	"node/internal/diskmon": {
		MayUse: []string{
			"storage/columnar",
			"storage/kv",
			"storage/statemachine",
			"storage/stream",
		},
	},
	"node/internal/jwks": {
		MayUse: []string{
			"queryprocessor/auth",
			"queryprocessor/auth/jose",
			"queryprocessor/authz",
		},
	},
	"node/internal/streamupkeep": {
		MayUse: []string{
			"commitrequest",
			"format/keyspace",
			"format/keyspace/consumerkey",
			"format/keyspace/streamkey",
			"format/logentry",
			"node/internal/shardcommit",
			"outbox",
			"queryprocessor/catalog",
			"storage/statemachine",
			"storage/stream",
		},
		MayTestUse: []string{
			"storage/columnar",
			"storage/kv",
		},
	},
	"node/internal/consumerupkeep": {
		MayUse: []string{
			"adjudicator",
			"commitrequest",
			"format/keyspace",
			"format/keyspace/consumerkey",
			"format/keyspace/streamkey",
			"format/logentry",
			"format/shardmap",
			"node/internal/shardcommit",
			"node/internal/streamupkeep",
			"queryprocessor/catalog",
			"storage/statemachine",
		},
		MayTestUse: []string{
			"storage/columnar",
			"storage/kv",
			"storage/stream",
		},
	},
	"node/internal/nodemetrics": {
		MayUse: []string{
			"adjudicator",
			"format/keyspace/consumerkey",
			"format/keyspace/outboxkey",
			"format/logentry",
			"node/internal/streamupkeep",
			"queryprocessor",
			"queryprocessor/access",
			"queryprocessor/catalog",
			"queryprocessor/types/tenant",
			"storage/kv",
			"storage/statemachine",
		},
	},
	"delivery": {
		MayUse: []string{
			"commitrequest",
			"format/keyspace",
			"format/keyspace/streamkey",
			"format/logentry",
			"queryprocessor/access/codec",
			"queryprocessor/auth",
			"queryprocessor/authz",
			"queryprocessor/catalog",
			"queryprocessor/types",
			"queryprocessor/types/tenant",
		},
		MayTestUse: []string{
			"queryprocessor/auth/internalcap",
		},
	},
	"outbox": {
		MayUse: []string{
			"commitrequest",
			"format/keyspace",
			"format/keyspace/outboxkey",
			"format/logentry",
			"format/shardmap",
		},
	},
	"process/config": {
		MayUse: []string{
			"queryprocessor/types/timeval",
		},
	},
	"process/halt": {
		MayUse:     []string{"format/logentry"},
		MayTestUse: []string{"journal"},
	},
	"backup": {
		MayUse: []string{
			"backup/objstore",
			"format/backupfmt",
			"format/logentry",
		},
	},
	"backup/objstore": {
		MayUse: []string{
			"format/backupfmt",
		},
		MayTestUse: []string{
			"format/logentry",
		},
	},
}
