use oracle::Connection;

use crate::{Error, optional};

const ADD_DUE: &str = include_str!("../../migrations/0004_scheduled_due_at.sql");
const ADD_CHECK: &str = include_str!("../../migrations/0005_scheduled_state.sql");
const DROP_OLD: &str = include_str!("../../migrations/0006_allow_scheduled.sql");
const CREATE_CUSTODY: &str = include_str!("../../migrations/0001_custody.sql");
const INCOMPATIBLE: &str = "incompatible oracle scheduled inbox schema";

pub(super) fn initialize(connection: &Connection) -> Result<(), Error> {
    let due = due_column(connection)?;
    let replacement = state_check(connection, "RADDLE_CUSTODY_SCHEDULE_CK", ADD_CHECK, ")")?;
    let old = state_check(connection, "RADDLE_CUSTODY_STATE", CREATE_CUSTODY, ")\n)")?;
    // Select the suffix without treating any failed DDL as a success.
    for sql in pending_steps(due, replacement, old)? {
        connection.execute(sql, &[])?;
    }
    Ok(())
}

fn pending_steps(
    due: bool,
    replacement: bool,
    old: bool,
) -> Result<&'static [&'static str], Error> {
    match (due, replacement, old) {
        (false, false, true) => Ok(&[ADD_DUE, ADD_CHECK, DROP_OLD]),
        (true, false, true) => Ok(&[ADD_CHECK, DROP_OLD]),
        (true, true, true) => Ok(&[DROP_OLD]),
        (true, true, false) => Ok(&[]),
        _ => Err(Error::Invalid(INCOMPATIBLE)),
    }
}

fn due_column(connection: &Connection) -> Result<bool, Error> {
    let column: Option<(String, String, Option<u64>, String, String)> =
        optional(connection.query_row_as(
            "SELECT data_type, nullable, default_length, virtual_column, hidden_column
             FROM user_tab_cols
             WHERE table_name = 'RADDLE_CUSTODY' AND column_name = 'SCHEDULED_AT'",
            &[],
        ))?;
    let Some((kind, nullable, default_length, virtual_column, hidden_column)) = column else {
        return Ok(false);
    };
    if kind != "TIMESTAMP(9) WITH TIME ZONE"
        || nullable != "Y"
        || default_length.is_some()
        || virtual_column != "NO"
        || hidden_column != "NO"
    {
        return Err(Error::Invalid(INCOMPATIBLE));
    }
    Ok(true)
}

fn state_check(
    connection: &Connection,
    name: &str,
    ddl: &str,
    suffix: &str,
) -> Result<bool, Error> {
    let check: Option<(String, String, String, String, Option<String>)> =
        optional(connection.query_row_as(
            "SELECT constraint_type, status, validated, deferrable, search_condition_vc
             FROM user_constraints
             WHERE table_name = 'RADDLE_CUSTODY' AND constraint_name = :1
               AND SYS_CONTEXT('USERENV','CURRENT_SCHEMA') = SYS_CONTEXT('USERENV','SESSION_USER')",
            &[&name],
        ))?;
    let Some((kind, status, validated, deferrable, condition)) = check else {
        return Ok(false);
    };
    if kind != "C"
        || status != "ENABLED"
        || validated != "VALIDATED"
        || deferrable != "NOT DEFERRABLE"
        || !condition.is_some_and(|condition| same_condition(&condition, ddl, suffix))
    {
        return Err(Error::Invalid(INCOMPATIBLE));
    }
    Ok(true)
}

fn same_condition(actual: &str, ddl: &str, suffix: &str) -> bool {
    ddl.split_once(" CHECK (")
        .and_then(|(_, check)| check.trim_end().strip_suffix(suffix))
        .is_some_and(|expected| {
            actual
                .split_ascii_whitespace()
                .eq(expected.split_ascii_whitespace())
        })
}

#[cfg(test)]
mod tests {
    use super::{ADD_CHECK, ADD_DUE, CREATE_CUSTODY, DROP_OLD, pending_steps, same_condition};

    #[test]
    fn only_installation_prefixes_can_resume() {
        for (shape, expected) in [
            ((false, false, true), &([ADD_DUE, ADD_CHECK, DROP_OLD])[..]),
            ((true, false, true), &[ADD_CHECK, DROP_OLD]),
            ((true, true, true), &[DROP_OLD]),
            ((true, true, false), &[]),
        ] {
            assert_eq!(
                pending_steps(shape.0, shape.1, shape.2).ok(),
                Some(expected)
            );
        }
        for (due, replacement, old) in [
            (false, false, false),
            (false, true, false),
            (false, true, true),
            (true, false, false),
        ] {
            assert!(pending_steps(due, replacement, old).is_err());
        }
    }

    #[test]
    fn check_text_matches_the_migration_without_relaxing_data_literals() {
        let original = "(lane = 'I' AND state = 'P' AND handled_at IS NULL) OR
                        (lane = 'I' AND state = 'H' AND handled_at IS NOT NULL) OR
                        (lane = 'O' AND state = 'O' AND handled_at IS NULL)";
        let replacement = "(lane = 'I' AND state = 'S' AND scheduled_at IS NOT NULL AND handled_at IS NULL) OR
                           (lane = 'I' AND state = 'P' AND scheduled_at IS NULL AND handled_at IS NULL) OR
                           (lane = 'I' AND state = 'H' AND scheduled_at IS NULL AND handled_at IS NOT NULL) OR
                           (lane = 'O' AND state = 'O' AND scheduled_at IS NULL AND handled_at IS NULL)";
        assert!(same_condition(original, CREATE_CUSTODY, ")\n)"));
        assert!(same_condition(replacement, ADD_CHECK, ")"));
        assert!(!same_condition(original, ADD_CHECK, ")"));
        assert!(!same_condition(
            &replacement.replace("'S'", "'s'"),
            ADD_CHECK,
            ")"
        ));
        assert!(!same_condition(
            &replacement.replace("'S'", "' S '"),
            ADD_CHECK,
            ")"
        ));
    }
}
