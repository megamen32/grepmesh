//! A small transactional revision of the two row maps used by the paced count.
//! Unrelated metadata/journal writes must not invalidate a multi-page sample.
use rusqlite::{Connection, Result};

pub(super) fn schema(connection: &Connection) -> Result<()> {
    // Metadata can be cleared independently of the maps. A separate singleton
    // survives that operation and needs no expensive initial count or backfill.
    // Install all triggers atomically before a service starts sampling.
    connection.execute_batch(
        "BEGIN IMMEDIATE;
         CREATE TABLE IF NOT EXISTS grepmesh_document_count_revision (
             singleton INTEGER PRIMARY KEY CHECK(singleton=1),
             revision INTEGER NOT NULL
         );
         INSERT OR IGNORE INTO grepmesh_document_count_revision VALUES(1,0);
         CREATE TRIGGER IF NOT EXISTS grepmesh_count_document_insert
         AFTER INSERT ON grepmesh_document_rows BEGIN
             UPDATE grepmesh_document_count_revision SET revision=revision+1;
         END;
         CREATE TRIGGER IF NOT EXISTS grepmesh_count_document_delete
         AFTER DELETE ON grepmesh_document_rows BEGIN
             UPDATE grepmesh_document_count_revision SET revision=revision+1;
         END;
         CREATE TRIGGER IF NOT EXISTS grepmesh_count_document_move
         AFTER UPDATE ON grepmesh_document_rows WHEN OLD.rowid IS NOT NEW.rowid BEGIN
             UPDATE grepmesh_document_count_revision SET revision=revision+1;
         END;
         CREATE TRIGGER IF NOT EXISTS grepmesh_count_body_insert
         AFTER INSERT ON grepmesh_path_bodies BEGIN
             UPDATE grepmesh_document_count_revision SET revision=revision+1;
         END;
         CREATE TRIGGER IF NOT EXISTS grepmesh_count_body_delete
         AFTER DELETE ON grepmesh_path_bodies BEGIN
             UPDATE grepmesh_document_count_revision SET revision=revision+1;
         END;
         CREATE TRIGGER IF NOT EXISTS grepmesh_count_body_move
         AFTER UPDATE ON grepmesh_path_bodies WHEN OLD.rowid IS NOT NEW.rowid BEGIN
             UPDATE grepmesh_document_count_revision SET revision=revision+1;
         END;
         COMMIT;",
    )
}

pub(super) fn revision(connection: &Connection) -> Result<(i64, i64)> {
    let rows = connection.query_row(
        "SELECT revision FROM grepmesh_document_count_revision WHERE singleton=1",
        [],
        |row| row.get(0),
    )?;
    // Schema changes (including VACUUM, which can renumber rowids) are rare
    // and still invalidate a rowid-based sample.
    let schema = connection.pragma_query_value(None, "schema_version", |row| row.get(0))?;
    Ok((rows, schema))
}
