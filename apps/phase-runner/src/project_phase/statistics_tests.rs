use anyhow::Result;
use bigname_test_support::{TestDatabase, TestDatabaseConfig};
use sqlx::raw_sql;

use super::{Outcome, analyze_if_missing};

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
         CREATE ROLE {role} NOLOGIN;
         GRANT SELECT ON filled TO {role};
         SET ROLE {role};"
    ))
    .execute(pool)
    .await?;
    assert_eq!(analyze_if_missing(pool, "filled").await?, Outcome::Skipped);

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
