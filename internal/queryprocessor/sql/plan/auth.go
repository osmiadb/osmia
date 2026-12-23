package plan

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"

// CreateRole is the plan of CREATE ROLE.
type CreateRole struct{ bind.CreateRole }

// DropRole is the plan of DROP ROLE.
type DropRole struct{ bind.DropRole }

// GrantRole is the plan of GRANT <role> TO <role>.
type GrantRole struct{ bind.GrantRole }

// RevokeRole is the plan of REVOKE <role> FROM <role>.
type RevokeRole struct{ bind.RevokeRole }

// GrantPrivileges is the plan of GRANT <priv>, ... [ON ...] TO <role>.
type GrantPrivileges struct{ bind.GrantPrivileges }

// RevokePrivileges is the plan of REVOKE <priv>, ... [ON ...] FROM <role>.
type RevokePrivileges struct{ bind.RevokePrivileges }

// CreateToken is the plan of CREATE TOKEN.
type CreateToken struct{ bind.CreateToken }

// AlterToken is the plan of ALTER TOKEN.
type AlterToken struct{ bind.AlterToken }

// DropToken is the plan of DROP TOKEN.
type DropToken struct{ bind.DropToken }

// CreateTokenIssuer is the plan of CREATE TOKEN ISSUER.
type CreateTokenIssuer struct{ bind.CreateTokenIssuer }

// AlterTokenIssuer is the plan of ALTER TOKEN ISSUER.
type AlterTokenIssuer struct{ bind.AlterTokenIssuer }

// DropTokenIssuer is the plan of DROP TOKEN ISSUER.
type DropTokenIssuer struct{ bind.DropTokenIssuer }

func (*CreateRole) planned()        {}
func (*DropRole) planned()          {}
func (*GrantRole) planned()         {}
func (*RevokeRole) planned()        {}
func (*GrantPrivileges) planned()   {}
func (*RevokePrivileges) planned()  {}
func (*CreateToken) planned()       {}
func (*AlterToken) planned()        {}
func (*DropToken) planned()         {}
func (*CreateTokenIssuer) planned() {}
func (*AlterTokenIssuer) planned()  {}
func (*DropTokenIssuer) planned()   {}

func (*CreateRole) subplans() Subplans        { return Subplans{} }
func (*DropRole) subplans() Subplans          { return Subplans{} }
func (*GrantRole) subplans() Subplans         { return Subplans{} }
func (*RevokeRole) subplans() Subplans        { return Subplans{} }
func (*GrantPrivileges) subplans() Subplans   { return Subplans{} }
func (*RevokePrivileges) subplans() Subplans  { return Subplans{} }
func (*CreateToken) subplans() Subplans       { return Subplans{} }
func (*AlterToken) subplans() Subplans        { return Subplans{} }
func (*DropToken) subplans() Subplans         { return Subplans{} }
func (*CreateTokenIssuer) subplans() Subplans { return Subplans{} }
func (*AlterTokenIssuer) subplans() Subplans  { return Subplans{} }
func (*DropTokenIssuer) subplans() Subplans   { return Subplans{} }
