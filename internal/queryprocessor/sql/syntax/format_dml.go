package syntax

// FormatDMLJob returns canonical SQL for START JOB [CROSS TENANT] <statement>,
// preserving named parameter placeholders ($name) without substituting any
// parameter values.
func FormatDMLJob(j *StartJob) string {
	var f formatter
	f.b.WriteString("START JOB ")
	if j.CrossTenant {
		f.b.WriteString("CROSS TENANT ")
	}
	f.dmlJobStmt(j.Statement)
	return f.b.String()
}

// FormatDMLJobInner returns canonical SQL for the inner UPDATE or DELETE
// statement of a DML job, preserving named parameter placeholders ($name)
// without substituting any parameter values.
func FormatDMLJobInner(j *StartJob) string {
	var f formatter
	f.dmlJobStmt(j.Statement)
	return f.b.String()
}

func (f *formatter) dmlJobStmt(stmt Statement) {
	switch s := stmt.(type) {
	case *Update:
		f.b.WriteString("UPDATE ")
		f.objectName(s.Table)
		f.alias(s.Alias)
		f.b.WriteString(" SET ")
		for i, a := range s.Set {
			if i > 0 {
				f.b.WriteString(", ")
			}
			if a.Optional {
				f.b.WriteString("OPTIONAL ")
			}
			f.ident(a.Column)
			f.b.WriteString(" = ")
			f.expr(a.Value)
		}
		if s.Where != nil {
			f.b.WriteString(" WHERE ")
			f.expr(s.Where)
		}
	case *Delete:
		f.b.WriteString("DELETE FROM ")
		f.objectName(s.Table)
		f.alias(s.Alias)
		if s.Where != nil {
			f.b.WriteString(" WHERE ")
			f.expr(s.Where)
		}
	default:
		panic("syntax: FormatDMLJob expects an UPDATE or DELETE statement") // unreachable: callers pass validated UPDATE/DELETE DML jobs
	}
}
