package sysview

import (
	"cmp"
	"encoding/hex"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func readRoles(c *Context, yield func(row systemviews.RolesRow[types.Value]) error) error {
	roles, err := catalog.LoadRoles(c.names())
	if err != nil {
		return err
	}
	for _, r := range catalog.SortedRoles(roles) {
		if err := c.Acct.Pass(len(r.Name.String())); err != nil {
			return err
		}
		memberOf := make([]types.Value, len(r.MemberOf))
		for i, m := range r.MemberOf {
			memberOf[i] = types.StringValue(m.String())
		}
		closure := catalog.ExpandRoleClosure(roles, r.MemberOf)
		inherited := make([]types.Value, len(closure))
		for i, m := range closure {
			inherited[i] = types.StringValue(m.String())
		}
		if err := yield(systemviews.RolesRow[types.Value]{
			Name:           types.StringValue(r.Name.String()),
			BuiltIn:        types.BoolValue(r.BuiltIn),
			MemberOf:       types.ArrayValue(memberOf),
			InheritedRoles: types.ArrayValue(inherited),
		}); err != nil {
			return err
		}
	}
	return nil
}

func readGrants(c *Context, yield func(row systemviews.GrantsRow[types.Value]) error) error {
	span := catalog.GrantSpan()
	return c.names()(span.Start, span.End, func(key, value []byte) error {
		if err := c.Acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		keyGrant, err := catalog.DecodeGrantKey(key)
		if err != nil {
			return err
		}
		rec, err := catalog.DecodeGrantRecord(value)
		if err != nil {
			return err
		}
		if rec != keyGrant {
			return fmt.Errorf("grant key disagrees with grant record value")
		}
		privName, ok := catalog.PrivilegeName(rec.Privilege)
		if !ok {
			return fmt.Errorf("grant record has unknown privilege %d", uint8(rec.Privilege))
		}
		if !rec.Target.Valid() {
			return fmt.Errorf("grant record has invalid target")
		}
		type grantCols struct{ objType, schema, object types.Value }
		obj := func(k catalog.GrantTargetKind) func(s, o types.ValidName) grantCols {
			return func(s, o types.ValidName) grantCols {
				return grantCols{types.StringValue(k.SysviewType()), types.StringValue(s.String()), types.StringValue(o.String())}
			}
		}
		cols := rec.Target.Match(catalog.GrantTargetCases[grantCols]{
			Instance: func() grantCols {
				return grantCols{types.Null(), types.Null(), types.Null()}
			},
			Schema: func(s types.ValidName) grantCols {
				return grantCols{types.StringValue(catalog.GrantTargetSchema.SysviewType()), types.StringValue(s.String()), types.Null()}
			},
			TenantType: obj(catalog.GrantTargetTenantType),
			Table:      obj(catalog.GrantTargetTable),
			Stream:     obj(catalog.GrantTargetStream),
			Queue:      obj(catalog.GrantTargetQueue),
			Consumer:   obj(catalog.GrantTargetConsumer),
			Schedule:   obj(catalog.GrantTargetSchedule),
			Event:      obj(catalog.GrantTargetEvent),
		})
		return yield(systemviews.GrantsRow[types.Value]{
			RoleName:   types.StringValue(rec.Role.String()),
			Privilege:  types.StringValue(privName),
			ObjectType: cols.objType,
			SchemaName: cols.schema,
			ObjectName: cols.object,
		})
	})
}

func readTokens(c *Context, yield func(row systemviews.TokensRow[types.Value]) error) error {
	type tokenRow struct {
		id  ids.ObjectID
		rec catalog.TokenRecord
	}
	var tokens []tokenRow
	span := catalog.TokenSpan()
	if err := c.names()(span.Start, span.End, func(key, value []byte) error {
		if err := c.Acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		id, err := catalog.DecodeTokenKey(key)
		if err != nil {
			return err
		}
		rec, err := catalog.DecodeTokenRecord(value)
		if err != nil {
			return err
		}
		tokens = append(tokens, tokenRow{id: id, rec: rec})
		return nil
	}); err != nil {
		return err
	}
	slices.SortFunc(tokens, func(a, b tokenRow) int {
		if c := cmp.Compare(a.rec.Name.String(), b.rec.Name.String()); c != 0 {
			return c
		}
		return cmp.Compare(a.id, b.id)
	})
	for _, tr := range tokens {
		if err := c.Acct.Pass(len(tr.rec.Name.String())); err != nil {
			return err
		}
		sum := tr.rec.Digest.Sum()
		created, ok := timeval.TimestampFromMicros(int64(ids.EpochMicrosOf(tr.rec.CreatedAt)))
		if !ok {
			return fmt.Errorf("token %d created_at %d microseconds is outside TIMESTAMP range", tr.id, ids.EpochMicrosOf(tr.rec.CreatedAt))
		}
		expires := types.Null()
		if exp, hasExp := tr.rec.ExpiresAt.Get(); hasExp {
			ts, ok := timeval.TimestampFromMicros(int64(ids.EpochMicrosOf(exp)))
			if !ok {
				return fmt.Errorf("token %d expires_at %d microseconds is outside TIMESTAMP range", tr.id, ids.EpochMicrosOf(exp))
			}
			expires = types.TimestampValue(ts)
		}
		lastUsed := types.Null()
		if c.Server.TokenLastUsed != nil {
			if at, used := c.Server.TokenLastUsed(tr.id); used {
				ts, ok := timeval.TimestampFromMicros(int64(ids.EpochMicrosOf(at)))
				if !ok {
					return fmt.Errorf("token %d last_used_at %d microseconds is outside TIMESTAMP range", tr.id, ids.EpochMicrosOf(at))
				}
				lastUsed = types.TimestampValue(ts)
			}
		}
		if err := yield(systemviews.TokensRow[types.Value]{
			Name:       types.StringValue(tr.rec.Name.String()),
			Role:       types.StringValue(tr.rec.Role.String()),
			Sha256:     types.StringValue(hex.EncodeToString(sum[:])),
			CreatedAt:  types.TimestampValue(created),
			ExpiresAt:  expires,
			LastUsedAt: lastUsed,
		}); err != nil {
			return err
		}
	}
	return nil
}

func readTokenIssuers(c *Context, yield func(row systemviews.TokenIssuersRow[types.Value]) error) error {
	type issuerRow struct {
		id  ids.ObjectID
		rec catalog.TokenIssuerRecord
	}
	var issuers []issuerRow
	span := catalog.IssuerSpan()
	if err := c.names()(span.Start, span.End, func(key, value []byte) error {
		if err := c.Acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		id, err := catalog.DecodeIssuerKey(key)
		if err != nil {
			return err
		}
		rec, err := catalog.DecodeTokenIssuerRecord(value)
		if err != nil {
			return err
		}
		issuers = append(issuers, issuerRow{id: id, rec: rec})
		return nil
	}); err != nil {
		return err
	}
	slices.SortFunc(issuers, func(a, b issuerRow) int {
		if c := cmp.Compare(a.rec.Name.String(), b.rec.Name.String()); c != 0 {
			return c
		}
		return cmp.Compare(a.id, b.id)
	})
	for _, ir := range issuers {
		if err := c.Acct.Pass(len(ir.rec.Name.String())); err != nil {
			return err
		}
		subject := types.Null()
		if sub, ok := ir.rec.Subject.Get(); ok {
			subject = types.StringValue(sub.CatalogText())
		}
		roles := make([]types.Value, len(ir.rec.Roles))
		for i, r := range ir.rec.Roles {
			roles[i] = types.StringValue(r.String())
		}
		roleClaim := types.Null()
		if rc, ok := ir.rec.RoleClaim.Get(); ok {
			roleClaim = types.StringValue(rc.String())
		}
		tenantType := types.Null()
		tenantClaim := types.Null()
		if ten, ok := ir.rec.Tenant.Get(); ok {
			tenantType = types.StringValue(ten.TypeName.QualifiedName())
			tenantClaim = types.StringValue(ten.Claim.String())
		}
		if err := yield(systemviews.TokenIssuersRow[types.Value]{
			Name:        types.StringValue(ir.rec.Name.String()),
			Issuer:      types.StringValue(ir.rec.Issuer.String()),
			JwksUrl:     types.StringValue(ir.rec.JWKSURL.String()),
			Audience:    types.StringValue(ir.rec.Audience.String()),
			Subject:     subject,
			Roles:       types.ArrayValue(roles),
			RoleClaim:   roleClaim,
			TenantType:  tenantType,
			TenantClaim: tenantClaim,
		}); err != nil {
			return err
		}
	}
	return nil
}

func readTokenIssuerStats(c *Context, yield func(row systemviews.TokenIssuerStatsRow[types.Value]) error) error {
	if c.Server.TokenIssuerStats == nil {
		return nil
	}
	stats := slices.Clone(c.Server.TokenIssuerStats())
	slices.SortFunc(stats, func(a, b TokenIssuerStat) int {
		if c := cmp.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return cmp.Compare(a.NodeID, b.NodeID)
	})
	for _, st := range stats {
		if err := c.Acct.Pass(len(st.Name) + len(st.NodeID)); err != nil {
			return err
		}
		fetchedAt := types.Null()
		if at, ok := st.JwksFetchedAt.Get(); ok {
			ts, ok := timeval.TimestampFromMicros(int64(ids.EpochMicrosOf(at)))
			if !ok {
				return fmt.Errorf("token issuer jwks_fetched_at %d microseconds is outside TIMESTAMP range", ids.EpochMicrosOf(at))
			}
			fetchedAt = types.TimestampValue(ts)
		}
		if err := yield(systemviews.TokenIssuerStatsRow[types.Value]{
			Name:             types.StringValue(st.Name),
			NodeId:           types.StringValue(st.NodeID),
			JwksFetchFailing: types.BoolValue(st.JwksFetchFailing),
			JwksFetchedAt:    fetchedAt,
		}); err != nil {
			return err
		}
	}
	return nil
}
