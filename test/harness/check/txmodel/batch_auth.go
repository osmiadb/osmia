package txmodel

// HasCreatedRole reports whether any CREATE ROLE statement created a new role
// in b (and therefore allocated a RoleID from id_counter). IF NOT EXISTS
// no-ops on an existing role do not allocate an ID.
func (b *BatchRun) HasCreatedRole() bool { return b.auth.HasCreatedRole() }
