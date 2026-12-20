package main

var journalComponents = map[string]Component{
	"journal": {
		MayUse:     []string{"format/logentry"},
		MayTestUse: []string{"journal/mem"},
	},
	"journal/commitlog": {
		MayUse: []string{
			"journal",
			"format/ids",
			"format/logentry",
		},
	},
	"journal/mem": {
		MayUse: []string{
			"journal",
			"format/ids",
			"format/logentry",
		},
	},
	"commitrequest": {
		MayUse: []string{
			"format/ids",
			"format/keyspace",
			"format/keyspace/bitmap",
			"format/keyspace/consumerkey",
			"format/keyspace/outboxkey",
			"format/keyspace/streamkey",
			"format/keyspace/tablekey",
			"format/logentry",
		},
	},
}
