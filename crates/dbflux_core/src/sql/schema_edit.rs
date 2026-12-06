use crate::{CodeGenCapabilities, DatabaseCategory, MutationPolicy};

/// Why a connection cannot be edited in the schema designer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaEditUnavailable {
    NotRelational,
    ReadOnly,
    NoDdl,
}

/// Decides whether the schema designer can edit a connection, from capability
/// data alone. The sidebar entry points and the diagram's Edit switch both
/// call this, so they cannot disagree about which connections are editable.
///
/// The category is checked first: a connection that is not relational never
/// offers the designer, whatever its policy.
pub fn schema_edit_access(
    policy: MutationPolicy,
    category: DatabaseCategory,
    code_gen: CodeGenCapabilities,
) -> Result<(), SchemaEditUnavailable> {
    if category != DatabaseCategory::Relational {
        return Err(SchemaEditUnavailable::NotRelational);
    }
    if policy == MutationPolicy::ReadOnly {
        return Err(SchemaEditUnavailable::ReadOnly);
    }
    let any_ddl = CodeGenCapabilities::CREATE_TABLE
        | CodeGenCapabilities::ALTER_TABLE
        | CodeGenCapabilities::ADD_COLUMN
        | CodeGenCapabilities::ADD_FOREIGN_KEY;
    if !code_gen.intersects(any_ddl) {
        return Err(SchemaEditUnavailable::NoDdl);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const FULL: CodeGenCapabilities = CodeGenCapabilities::CREATE_TABLE;

    #[test]
    fn a_relational_connection_that_can_generate_ddl_is_editable() {
        for policy in [MutationPolicy::Allowed, MutationPolicy::ApprovalRequired] {
            assert_eq!(
                schema_edit_access(policy, DatabaseCategory::Relational, FULL),
                Ok(())
            );
        }
    }

    #[test]
    fn each_refusal_has_its_own_reason() {
        assert_eq!(
            schema_edit_access(MutationPolicy::ReadOnly, DatabaseCategory::Relational, FULL),
            Err(SchemaEditUnavailable::ReadOnly)
        );
        assert_eq!(
            schema_edit_access(MutationPolicy::Allowed, DatabaseCategory::Document, FULL),
            Err(SchemaEditUnavailable::NotRelational)
        );
        assert_eq!(
            schema_edit_access(
                MutationPolicy::Allowed,
                DatabaseCategory::Relational,
                CodeGenCapabilities::CREATE_INDEX
            ),
            Err(SchemaEditUnavailable::NoDdl)
        );
    }

    #[test]
    fn the_category_decides_before_the_policy_and_the_capabilities() {
        assert_eq!(
            schema_edit_access(
                MutationPolicy::ReadOnly,
                DatabaseCategory::KeyValue,
                CodeGenCapabilities::empty()
            ),
            Err(SchemaEditUnavailable::NotRelational)
        );
        assert_eq!(
            schema_edit_access(
                MutationPolicy::ReadOnly,
                DatabaseCategory::Relational,
                CodeGenCapabilities::empty()
            ),
            Err(SchemaEditUnavailable::ReadOnly)
        );
    }

    #[test]
    fn any_one_ddl_capability_is_enough() {
        for capability in [
            CodeGenCapabilities::CREATE_TABLE,
            CodeGenCapabilities::ALTER_TABLE,
            CodeGenCapabilities::ADD_COLUMN,
            CodeGenCapabilities::ADD_FOREIGN_KEY,
        ] {
            assert_eq!(
                schema_edit_access(
                    MutationPolicy::Allowed,
                    DatabaseCategory::Relational,
                    capability
                ),
                Ok(())
            );
        }
    }
}
