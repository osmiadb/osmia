package txmodel

import "github.com/osmiadb/osmia/internal/queryprocessor/catalog"

func queueDefInBatch(b *BatchRun, id catalog.ObjectID) (*catalog.Queue, bool) {
	if b.ch != nil {
		if q := b.ch.Queues[id]; q != nil {
			return q, true
		}
	}
	q := b.model.queues[id]
	return q, q != nil
}

func queueByNameInBatch(b *BatchRun, name string) (catalog.ObjectID, bool) {
	if b.ddl.StreamDropped(name) {
		return 0, false
	}
	if b.ch != nil {
		if id, ok := b.ch.StreamNames[name]; ok {
			if _, isQ := queueDefInBatch(b, id); isQ {
				return id, true
			}
		}
	}
	if id, ok := b.model.streams[name]; ok {
		if _, isQ := queueDefInBatch(b, id); isQ {
			return id, true
		}
	}
	return 0, false
}

func consumerByNameInBatch(b *BatchRun, name string) (catalog.ObjectID, bool) {
	if b.ch != nil {
		if id, ok := b.ch.ConsumerNames[name]; ok {
			return id, true
		}
	}
	id, ok := b.model.consumers[name]
	return id, ok
}
