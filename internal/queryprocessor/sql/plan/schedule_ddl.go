package plan

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"

// CreateSchedule is the plan of a CREATE SCHEDULE.
type CreateSchedule struct{ bind.CreateSchedule }

// AlterSchedule is the plan of an ALTER SCHEDULE.
type AlterSchedule struct{ bind.AlterSchedule }

// DropSchedule is the plan of a DROP SCHEDULE.
type DropSchedule struct{ bind.DropSchedule }

func (*CreateSchedule) planned() {}
func (*AlterSchedule) planned()  {}
func (*DropSchedule) planned()   {}

func (*CreateSchedule) subplans() Subplans { return Subplans{} }
func (*AlterSchedule) subplans() Subplans  { return Subplans{} }
func (*DropSchedule) subplans() Subplans   { return Subplans{} }
