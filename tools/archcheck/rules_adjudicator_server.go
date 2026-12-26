package main

var adjudicatorServerComponents = map[string]Component{
	"keyrange": {
		MayUse: []string{
			"commitrequest",
			"format/logentry",
		},
	},
	"commithistory": {
		MayUse: []string{
			"commitrequest",
			"format/keyspace/tablekey",
			"format/logentry",
			"keyrange",
		},
		MayTestUse: []string{
			"format/keyspace",
			"format/keyspace/bitmap",
		},
	},
	"adjudicator": {
		MayUse: []string{
			"adjudicator/internal/dropfence",
			"adjudicator/internal/entrywrites",
			"adjudicator/internal/journalroom",
			"adjudicator/internal/ring",
			"adjudicator/internal/kvcache",
			"adjudicator/internal/kvstage",
			"adjudicator/internal/outboxstage",
			"commithistory",
			"commitrequest",
			"format/keyspace",
			"format/keyspace/bitmap",
			"format/keyspace/consumerkey",
			"format/keyspace/streamkey",
			"format/keyspace/tablekey",
			"format/logentry",
			"keyrange",
		},
		MayTestUse: []string{
			"format/keyspace/outboxkey",
		},
	},
	"adjudicator/internal/dropfence": {},
	"adjudicator/internal/entrywrites": {
		MayUse: []string{
			"commitrequest",
			"format/keyspace/consumerkey",
			"format/keyspace/streamkey",
			"format/logentry",
		},
		MayTestUse: []string{
			"format/keyspace",
		},
	},
	"adjudicator/internal/journalroom": {
		MayUse: []string{
			"format/logentry",
		},
	},
	"adjudicator/internal/ring": {},
	"adjudicator/internal/kvcache": {
		MayUse: []string{
			"commitrequest",
			"format/keyspace",
			"format/logentry",
		},
	},
	"adjudicator/internal/kvstage": {
		MayUse: []string{
			"adjudicator/internal/kvcache",
			"commitrequest",
			"format/keyspace",
			"format/logentry",
		},
	},
	"adjudicator/internal/outboxstage": {
		MayUse: []string{
			"adjudicator/internal/kvcache",
			"adjudicator/internal/kvstage",
			"commitrequest",
			"format/keyspace",
			"format/keyspace/outboxkey",
			"format/logentry",
		},
	},
	"server": {
		MayUse: []string{
			"delivery",
			"queryprocessor",
			"queryprocessor/auth",
			"queryprocessor/auth/internalcap",
			"queryprocessor/authz",
			"queryprocessor/types",
			"process/config",
			"process/halt",
			"queryprocessor/types/tenant",
			"queryprocessor/types/wirevalue",
			"server/internal/boundary",
			"server/internal/conns",
			"server/internal/consumegate",
			"server/internal/idempotency",
			"server/internal/lifecycle",
			"server/internal/session",
			"server/internal/tlsreload",
		},
		MayTestUse: []string{
			"queryprocessor/auth/jose",
		},
	},
	"server/internal/boundary": {
		MayUse: []string{
			"queryprocessor/types",
		},
	},
	"server/internal/conns":       {},
	"server/internal/consumegate": {},
	"server/internal/idempotency": {
		MayUse: []string{
			"queryprocessor",
		},
	},
	"server/internal/lifecycle": {
		MayUse: []string{
			"delivery",
			"process/config",
			"process/halt",
			"queryprocessor",
			"queryprocessor/auth",
			"queryprocessor/authz",
			"server/internal/conns",
		},
	},
	"server/internal/session": {
		MayUse: []string{
			"queryprocessor/auth",
			"queryprocessor/authz",
		},
		MayTestUse: []string{
			"queryprocessor/types",
		},
	},
	"server/internal/tlsreload": {},
	"server/boot": {
		MayUse: []string{
			"backup",
			"backup/objstore",
			"node",
			"process/halt",
			"server",
			"server/internal/session",
			"server/internal/tlsreload",
		},
		MayTestUse: []string{
			"process/config",
		},
	},
	"cli": {
		MayUse: []string{
			"queryprocessor/authmanifest",
			"queryprocessor/sql/bind",
			"queryprocessor/sql/syntax",
			"queryprocessor/types",
			"queryprocessor/types/cast",
			"queryprocessor/types/wirevalue",
		},
	},
}
