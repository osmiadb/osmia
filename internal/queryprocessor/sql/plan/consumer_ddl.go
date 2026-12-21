package plan

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"

// CreateConsumer is the plan of a CREATE CONSUMER.
type CreateConsumer struct{ bind.CreateConsumer }

// AlterConsumer is the plan of an ALTER CONSUMER.
type AlterConsumer struct{ bind.AlterConsumer }

// DropConsumer is the plan of a DROP CONSUMER.
type DropConsumer struct{ bind.DropConsumer }

func (*CreateConsumer) planned() {}
func (*AlterConsumer) planned()  {}
func (*DropConsumer) planned()   {}

func (*CreateConsumer) subplans() Subplans { return Subplans{} }
func (*AlterConsumer) subplans() Subplans  { return Subplans{} }
func (*DropConsumer) subplans() Subplans   { return Subplans{} }
