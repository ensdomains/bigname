use anyhow::Result;
use bigname_test_support::{TestDatabase, TestDatabaseConfig};
use sqlx::raw_sql;

use super::{LOCK_TIMEOUT, Outcome, analyze_if_missing};

/// PostgreSQL answers `ANALYZE` of a table the role does not own with a warning and a success.
#[tokio::test]
async fn a_table_postgres_skips_does_not_count_as_analyzed() -> Result<()> {
    // One connection, so that the role set on it is the one the statements run under.
    let config = TestDatabaseConfig::new("statistics_skipped").pool_max_connections(1);
    let database = TestDatabase::create(config).await?;
    let pool = database.pool();
    let role = format!("role_{}", database.database_name());
    raw_sql(&format!(
        "CREATE TABLE filled (value int) WITH (autovacuum_enabled = off);
         INSERT INTO filled SELECT generate_series(1, 100);
         CREATE INDEX ON filled (value);
         CREATE TABLE emptied (value int) WITH (autovacuum_enabled = off);
         INSERT INTO emptied SELECT generate_series(1, 100);
         DELETE FROM emptied;
         CREATE TABLE filled_later (value int) WITH (autovacuum_enabled = off);
         ANALYZE filled_later;
         INSERT INTO filled_later SELECT generate_series(1, 100);
         CREATE ROLE {role} NOLOGIN;
         GRANT SELECT ON filled, filled_later TO {role};
         SET ROLE {role};"
    ))
    .execute(pool)
    .await?;
    assert_eq!(analyze_if_missing(pool, "filled").await?, Outcome::Skipped);
    // The `ANALYZE` of the empty table left a row count of 0.
    assert_eq!(
        analyze_if_missing(pool, "filled_later").await?,
        Outcome::Skipped
    );

    raw_sql(&format!(
        "RESET ROLE; DROP OWNED BY {role}; DROP ROLE {role};"
    ))
    .execute(pool)
    .await?;
    assert_eq!(analyze_if_missing(pool, "filled").await?, Outcome::Analyzed);
    assert_eq!(
        analyze_if_missing(pool, "filled").await?,
        Outcome::NotNeeded
    );
    assert_eq!(
        analyze_if_missing(pool, "emptied").await?,
        Outcome::Analyzed
    );
    database.cleanup().await
}

/// The look at a table's size waits for a lock too.
#[tokio::test]
async fn a_table_locked_against_every_read_is_given_up() -> Result<()> {
    let database = TestDatabase::create(TestDatabaseConfig::new("statistics_locked")).await?;
    let pool = database.pool();
    raw_sql(
        "CREATE TABLE locked (value int) WITH (autovacuum_enabled = off);
         INSERT INTO locked SELECT generate_series(1, 100);",
    )
    .execute(pool)
    .await?;
    let mut lock = pool.begin().await?;
    raw_sql("LOCK TABLE locked IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await?;
    let error = tokio::time::timeout(2 * LOCK_TIMEOUT, analyze_if_missing(pool, "locked"))
        .await?
        .expect_err("another session holds the lock");
    assert!(error.to_string().contains("lock timeout"), "{error}");
    lock.rollback().await?;
    assert_eq!(analyze_if_missing(pool, "locked").await?, Outcome::Analyzed);
    database.cleanup().await
}
