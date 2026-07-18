//! Small helpers shared by the Keystone-backed relational/graph/vector
//! modules for building and reading SQL text through
//! `tpt_keystone::executor::execute_query`.

use anyhow::{Context, Result};
use std::sync::Arc;
use tpt_keystone::executor::{execute_query, QueryResult};
use tpt_keystone::storage::database::Database;

/// Escape a string for embedding as a SQL text literal (doubles single
/// quotes, the standard SQL escape — matches the lexer's own unescaping in
/// `tpt_keystone::sql::lexer`).
pub fn sql_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Run `sql` against `db`, wrapping any failure with the offending statement
/// for easier debugging (Keystone's own error messages don't echo it back).
pub fn run(db: &Arc<Database>, sql: &str) -> Result<QueryResult> {
    execute_query(sql, db.clone()).with_context(|| format!("keystone query failed: {sql}"))
}

/// Decode one result cell as UTF-8 text, or `None` for SQL NULL.
pub fn cell_text(cell: &Option<Vec<u8>>) -> Option<String> {
    cell.as_ref()
        .map(|b| String::from_utf8_lossy(b).into_owned())
}

/// Look up a named column's text value within one result row, by field name.
pub fn col<'a>(result: &'a QueryResult, row: &'a [Option<Vec<u8>>], name: &str) -> Option<String> {
    let idx = result.fields.iter().position(|f| f.name == name)?;
    row.get(idx).and_then(cell_text)
}

/// Parse a column's text value as `u64`.
pub fn col_u64(result: &QueryResult, row: &[Option<Vec<u8>>], name: &str) -> Option<u64> {
    col(result, row, name)?.parse().ok()
}

/// Parse a column's text value as `bool` (stored as Postgres text `t`/`f`).
pub fn col_bool(result: &QueryResult, row: &[Option<Vec<u8>>], name: &str) -> Option<bool> {
    match col(result, row, name)?.as_str() {
        "t" | "true" => Some(true),
        "f" | "false" => Some(false),
        _ => None,
    }
}
