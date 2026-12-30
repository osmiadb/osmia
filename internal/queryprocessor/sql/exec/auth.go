package exec

import (
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

func (d ddlExecutor) execAuth(p plan.Plan, now time.Time) (Result, error) {
	switch p := p.(type) {
	case *plan.CreateRole:
		return Result{}, ddl.CreateRole(d.tx, p.Role, p.IfNotExists)
	case *plan.DropRole:
		return Result{}, ddl.DropRole(d.tx, p.Role, p.IfExists)
	case *plan.GrantRole:
		return Result{}, ddl.GrantRole(d.tx, p.Member, p.To)
	case *plan.RevokeRole:
		return Result{}, d.withLastAdminGuard(now, func() error {
			return ddl.RevokeRole(d.tx, p.Member, p.From)
		})
	case *plan.GrantPrivileges:
		for _, g := range p.Grants {
			if err := ddl.GrantPrivilege(d.tx, g); err != nil {
				return Result{}, err
			}
		}
		return Result{}, nil
	case *plan.RevokePrivileges:
		for _, g := range p.Grants {
			if err := ddl.RevokePrivilege(d.tx, g); err != nil {
				return Result{}, err
			}
		}
		return Result{}, nil
	case *plan.CreateToken:
		id, err := d.tx.NewObjectID()
		if err != nil {
			return Result{}, err
		}
		return Result{}, ddl.CreateToken(d.tx, id, catalog.TokenRecord{
			Name:      p.Name,
			Role:      p.Role,
			Digest:    p.Digest,
			CreatedAt: now,
			ExpiresAt: p.ExpiresAt,
		}, p.IfNotExists)
	case *plan.AlterToken:
		patch := ddl.TokenPatch{Role: p.Role, Digest: p.Digest, Expiry: p.Expiry}
		return Result{}, d.withLastAdminGuard(now, func() error {
			return ddl.AlterToken(d.tx, p.Name, patch)
		})
	case *plan.DropToken:
		return Result{}, d.withLastAdminGuard(now, func() error {
			return ddl.DropToken(d.tx, p.Name, p.IfExists)
		})
	case *plan.CreateTokenIssuer:
		id, err := d.tx.NewObjectID()
		if err != nil {
			return Result{}, err
		}
		return Result{}, ddl.CreateTokenIssuer(d.tx, id, catalog.TokenIssuerRecord{
			Name:      p.Name,
			Issuer:    p.Issuer,
			JWKSURL:   p.JWKSURL,
			Audience:  p.Audience,
			Subject:   p.Subject,
			Roles:     p.Roles,
			RoleClaim: p.RoleClaim,
			Tenant:    p.Tenant,
		}, p.IfNotExists)
	case *plan.AlterTokenIssuer:
		patch := ddl.TokenIssuerPatch{
			JWKSURL:     p.JWKSURL,
			Audience:    p.Audience,
			Subject:     p.Subject,
			Roles:       p.Roles,
			RoleClaim:   p.RoleClaim,
			TenantType:  p.TenantType,
			TenantClaim: p.TenantClaim,
		}
		return Result{}, d.withLastAdminGuard(now, func() error {
			return ddl.AlterTokenIssuer(d.tx, p.Name, patch)
		})
	case *plan.DropTokenIssuer:
		return Result{}, d.withLastAdminGuard(now, func() error {
			return ddl.DropTokenIssuer(d.tx, p.Name, p.IfExists)
		})
	}
	return Result{}, fmt.Errorf("the executor has no function for the plan %T", p)
}

func (d ddlExecutor) withLastAdminGuard(now time.Time, run func() error) error {
	nowWall := clock.WallOf(now)
	pre, err := ddl.CountUnboundAdminCredentials(d.tx, nowWall)
	if err != nil {
		return err
	}
	if err := run(); err != nil {
		return err
	}
	if pre >= 1 {
		d.registerLastAdminCheck(nowWall)
	}
	return nil
}

func (d ddlExecutor) registerLastAdminCheck(now clock.Wall) {
	d.tx.DeferDDLCheck(func(catalog.Reader) error {
		post, err := ddl.CountUnboundAdminCredentials(d.tx, now)
		if err != nil {
			return err
		}
		if post == 0 {
			return dberr.New(reasons.InvalidState, "cannot remove the last valid unbound admin credential")
		}
		return nil
	})
}
