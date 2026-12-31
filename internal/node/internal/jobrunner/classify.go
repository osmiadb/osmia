package jobrunner

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

type errSeverity uint8

const (
	sevNone errSeverity = iota
	sevLeader
	sevRetry
	sevDiskFull
	sevJob
	sevDefect
	sevUnreadable
	sevFatal
)

type reasonClass uint8

const (
	classDefect reasonClass = iota // zero value fails closed to defect
	classLeader
	classDiskFull
	classRetry
	classJob
)

var errReasonClasses = reasons.NewTable(reasons.Cases[reasonClass]{
	LeaderUnavailable:     classLeader,
	DiskFull:              classDiskFull,
	TxConflict:            classRetry,
	IssuerKeysUnavailable: classRetry,
	CommitResultUnknown:   classRetry,
	QueryKilled:           classRetry,
	JobInProgress:         classRetry,
	InvalidState:          classRetry,
	TenantNotDrained:      classRetry,
	TenantFenced:          classRetry,
	ObjectNotFound:        classRetry,
	BufferFull:            classRetry,
	TenantQuotaExceeded:   classRetry,
	SnapshotExpired:       classRetry,
	ServerBusy:            classRetry,
	DeadlineExceeded:      classRetry,
	Cancelled:             classRetry,
	CheckViolation:        classJob,
	NotNullViolation:      classJob,
	ReferenceViolation:    classJob,
	DependentsExist:       classJob,
	UniqueViolation:       classJob,
	NamedEventExists:      classJob,
	ObjectAlreadyExists:   classJob,
	InvalidValue:          classJob,
	ValueOutOfRange:       classJob,
	DivisionByZero:        classJob,
	TxTooLarge:            classJob,
	SizeLimitExceeded:     classJob,
	PermissionDenied:      classJob,
	AssertionFailed:       classDefect,
	ReceiptInvalid:        classDefect,
	WatermarkInvalid:      classDefect,
	IdempotencyKeyReused:  classDefect,
	SqlSyntax:             classDefect,
	TypeMismatch:          classDefect,
	TenantMismatch:        classDefect,
	InvalidRequest:        classDefect,
	Unauthenticated:       classDefect,
	Unimplemented:         classDefect,
	Internal:              classDefect,
})

type classifiedErr struct {
	sev   errSeverity
	err   error
	dbErr *dberr.Error
}

func considerErr(best *classifiedErr, cand classifiedErr) {
	if cand.sev > best.sev {
		*best = cand
	}
}

func severityForReason(r reasons.Error, allowJobFail bool) errSeverity {
	switch errReasonClasses.Get(r) {
	case classLeader:
		return sevLeader
	case classRetry:
		return sevRetry
	case classDiskFull:
		return sevDiskFull
	case classJob:
		if allowJobFail {
			return sevJob
		}
		return sevRetry
	case classDefect:
		return sevDefect
	default:
		return sevDefect
	}
}

// classifyError walks outer single-unwrap chains and nested errors.Join trees
// and returns the first branch of the highest severity. When allowJobFail is
// false, job-class reasons are converted to sevRetry before comparing branch
// severities.
func classifyError(err error, allowJobFail bool) classifiedErr {
	var best classifiedErr
	walkErr(err, allowJobFail, &best)
	return best
}

func asUnreadableNode(e error) (*queryprocessor.UnreadableJobStateError, bool) {
	ue, ok := e.(*queryprocessor.UnreadableJobStateError)
	return ue, ok
}

func asDBErrNode(e error) (*dberr.Error, bool) {
	de, ok := e.(*dberr.Error)
	return de, ok
}

func asDiskDefectNode(e error) (*diskerr.Error, bool) {
	de, ok := e.(*diskerr.Error)
	if ok && de != nil && de.Is(diskerr.ErrDefect) {
		return de, true
	}
	return nil, false
}

func isFatalNode(e error) bool {
	return halt.Fatal(e) || errors.Is(e, vfs.ErrStalled)
}

func walkErr(e error, allowJobFail bool, best *classifiedErr) {
	if e == nil || best.sev >= sevFatal {
		return
	}
	if halt.DirectFatal(e) {
		considerErr(best, classifiedErr{sev: sevFatal, err: e})
		return
	}
	if de, ok := asDiskDefectNode(e); ok {
		considerErr(best, classifiedErr{sev: sevDefect, err: de})
		walkHigherOnly(de.Unwrap(), true, best)
		return
	}
	if ue, ok := asUnreadableNode(e); ok {
		considerErr(best, classifiedErr{sev: sevUnreadable, err: ue})
		walkHigherOnly(ue.Unwrap(), false, best)
		return
	}
	if de, ok := asDBErrNode(e); ok {
		considerErr(best, classifiedErr{
			sev:   severityForReason(de.Reason(), allowJobFail),
			err:   de,
			dbErr: de,
		})
		// Keep a defined *dberr.Error reason class despite an untyped internal
		// cause, while still letting fatal or unreadable wrappers inside it win.
		walkHigherOnly(de.Unwrap(), true, best)
		return
	}
	// Descend before checking isFatalNode so an outer errors.Join or wrapper
	// never becomes the winning error when a child branch is fatal.
	if dberr.VisitChildren(e, func(c error) { walkErr(c, allowJobFail, best) }) {
		if best.sev < sevFatal && isFatalNode(e) {
			considerErr(best, classifiedErr{sev: sevFatal, err: e})
		}
		return
	}
	if isFatalNode(e) {
		considerErr(best, classifiedErr{sev: sevFatal, err: e})
		return
	}
	if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
		considerErr(best, classifiedErr{sev: sevRetry, err: e})
		return
	}
	considerErr(best, classifiedErr{sev: sevDefect, err: e})
}

func walkHigherOnly(e error, includeUnreadable bool, best *classifiedErr) {
	if e == nil || best.sev >= sevFatal {
		return
	}
	if halt.DirectFatal(e) {
		considerErr(best, classifiedErr{sev: sevFatal, err: e})
		return
	}
	if includeUnreadable {
		if ue, ok := asUnreadableNode(e); ok {
			considerErr(best, classifiedErr{sev: sevUnreadable, err: ue})
			walkHigherOnly(ue.Unwrap(), false, best)
			return
		}
	}
	dberr.VisitChildren(e, func(c error) { walkHigherOnly(c, includeUnreadable, best) })
	if best.sev < sevFatal && isFatalNode(e) {
		considerErr(best, classifiedErr{sev: sevFatal, err: e})
	}
}

type jobDefectCause struct {
	msg dberr.Msg
	err error
}

func (c jobDefectCause) Error() string { return c.msg.String() }
func (c jobDefectCause) Unwrap() error { return c.err }

// attachJobID attaches jobID to a non-*dberr.Error defect when known, keeping
// sevDefect severity and exposing only the safe detail of err. A
// diskerr.Defect mark stays outermost so halt.Detail preserves jobID alongside
// its safe text.
func attachJobID(cl classifiedErr, jobID opt.Val[ids.JobID]) error {
	if cl.sev != sevDefect || cl.dbErr != nil {
		return cl.err
	}
	jid, ok := jobID.Get()
	if !ok {
		return cl.err
	}
	cause := jobDefectCause{
		msg: dberr.Sprintf("job %s: %s", dberr.IdentOf(jid), halt.DetailMsg(cl.err)),
		err: cl.err,
	}
	if _, ok := asDiskDefectNode(cl.err); ok {
		return diskerr.Defect(cause)
	}
	return dberr.Internal(cause)
}
