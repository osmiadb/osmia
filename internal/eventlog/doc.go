// Package eventlog owns the EVENT append-only fact log domain extension, its
// commit-point decision logic, and its state encoding over internal/kvstage and
// internal/format/keyspace/eventkey.
//
// Boundary rules:
//   - internal/eventlog never imports internal/adjudicator or
//     internal/taskledger (enforced by tools/archcheck).
//   - internal/adjudicator never imports internal/eventlog, invoking registered
//     extensions solely through kvstage.DomainExtension.
package eventlog
