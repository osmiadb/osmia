package main

var journalComponents = map[string]Component{
	"journal": {
		MayUse:     []string{"format/logentry"},
		MayTestUse: []string{"journal/mem"},
	},
	"journal/gate": {
		MayUse: []string{"format/logentry"},
	},
	"journal/commitlog": {
		MayUse: []string{
			"journal",
			"journal/gate",
			"format/logentry",
			"journal/commitlog/internal/logstate",
			"journal/commitlog/internal/reclaim",
			"journal/commitlog/internal/segindex",
			"journal/commitlog/internal/walformat",
		},
	},
	"journal/commitlog/internal/logstate": {
		MayUse: []string{
			"journal",
			"journal/gate",
			"format/logentry",
			"journal/commitlog/internal/walformat",
		},
	},
	"journal/commitlog/internal/walformat": {
		MayUse: []string{
			"format/logentry",
		},
	},
	"journal/commitlog/internal/reclaim": {
		MayUse: []string{
			"format/logentry",
			"journal/commitlog/internal/logstate",
			"journal/commitlog/internal/segindex",
		},
		MayTestUse: []string{
			"journal/gate",
		},
	},
	"journal/commitlog/internal/segindex": {
		MayUse: []string{
			"journal",
			"format/logentry",
			"journal/commitlog/internal/logstate",
		},
		MayTestUse: []string{
			"journal/gate",
		},
	},
	"journal/mem": {
		MayUse: []string{
			"journal",
			"journal/gate",
			"format/logentry",
		},
	},
	"commitrequest": {
		MayUse: []string{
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
