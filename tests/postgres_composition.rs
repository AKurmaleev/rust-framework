//! Public-builder composition and physical decoding on an explicitly disposable PostgreSQL database.

use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use laravel::config::database::{ConnectionConfig, Database};
use laravel::db::{self, Builder, Condition, Connection, DatabaseError, DatabaseManager, Decode, Row, Value, col};

const NEEDLE: &str = "O'Reilly\\docs";
const CREATE: &str = "CREATE TEMP TABLE composition_documents (
    id BIGINT PRIMARY KEY, scope_id BIGINT NOT NULL, bucket TEXT NOT NULL,
    payload JSONB, label TEXT NOT NULL, nullable TEXT
)";
const SEED: &str = r#"INSERT INTO composition_documents VALUES
    (1,17,'a','{"a":null,"b":1,"tags":["x","y"]}',$needle$O'Reilly\docs$needle$,NULL),
    (2,17,'a','{"a":1,"tags":["x"]}','Alpha','keep'),
    (3,17,'b','{}','alpha',NULL),
    (4,17,'b',NULL,'beta',NULL),
    (5,17,'c','null','Gamma','keep'),
    (6,17,'c','["a","b"]','A_%',NULL),
    (7,17,'d','{"tags":[]}','Z','keep'),
    (8,18,'foreign','{"a":null,"b":1,"tags":["x","y"]}',$needle$O'Reilly\docs$needle$,NULL)"#;

fn compiler_connection() -> laravel::Result<Connection> {
    DatabaseManager::new(&Database::default(), ".")
        .connect(ConnectionConfig::new("postgres://compiler.invalid/never_connect"))
}

fn scoped(connection: &Connection, condition: Condition) -> Builder {
    connection
        .table("composition_documents")
        .filter(col("scope_id").eq(17_i64))
        .filter(condition)
}

fn keys() -> [Condition; 2] {
    [col("payload->a").json_has_key(), col("payload->b").json_has_key()]
}

#[test]
fn grouped_projection_preserves_where_then_having_bindings() -> laravel::Result<()> {
    let connection = compiler_connection()?;
    let query = scoped(
        &connection,
        db::any([col("nullable").ne("never"), col("label").eq(NEEDLE)]),
    )
    .select([col("bucket"), col("*").count()])
    .group_by(["bucket"])
    .having(col("*").count().ge(2_i64))
    .order_by("bucket")
    .limit(1)
    .offset(1);
    let sql = query.to_sql()?;
    assert!(sql.text().contains("group by \"bucket\" having count(*) >= $4"));
    assert!(sql.text().ends_with("limit 1 offset 1"));
    assert!(!sql.text().contains(NEEDLE));
    assert_eq!(
        sql.bindings(),
        &[17_i64.into(), "never".into(), NEEDLE.into(), 2_i64.into()]
    );
    assert_eq!(query.clone().to_sql()?.bindings(), sql.bindings());
    Ok(())
}

#[test]
fn json_null_and_nullable_or_preserve_typed_bindings() -> laravel::Result<()> {
    let connection = compiler_connection()?;
    let sql = scoped(
        &connection,
        db::any([col("payload").eq(Value::json(None::<i64>)), col("nullable").ne(NEEDLE)]),
    )
    .to_sql()?;
    assert_eq!(
        sql.text(),
        "select * from \"composition_documents\" where \"scope_id\" = $1 and (\"payload\" = $2 or \"nullable\" <> $3)"
    );
    assert_eq!(
        sql.bindings(),
        &[17_i64.into(), Value::json(None::<i64>), NEEDLE.into()]
    );
    Ok(())
}

fn live_connection() -> laravel::Result<Connection> {
    let url = std::env::var("LARAVEL_TEST_POSTGRES_URL")
        .map_err(|_| laravel::Error::msg("set LARAVEL_TEST_POSTGRES_URL to an isolated disposable database"))?;
    let parsed = url::Url::parse(&url).map_err(|_| laravel::Error::msg("invalid PostgreSQL test URL"))?;
    if !matches!(parsed.scheme(), "postgres" | "postgresql")
        || !matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
        || parsed.fragment().is_some()
        || !matches!(parsed.query(), None | Some("sslmode=disable" | "sslmode=require"))
        || matches!(parsed.path(), "" | "/" | "/postgres" | "/template0" | "/template1")
        || parsed.path().trim_start_matches('/').contains(['/', '%'])
    {
        return Err(laravel::Error::msg(
            "test URL must select a disposable loopback database, without connection overrides",
        ));
    }
    let mut config = ConnectionConfig::new(url)
        .initialize("SET statement_timeout = '5s'")
        .initialize("SET lock_timeout = '2s'")
        .initialize(CREATE)
        .initialize(SEED);
    config.max_connections = 1;
    DatabaseManager::new(&Database::default(), ".").connect(config)
}

async fn with_postgres<F, Fut>(run: F) -> laravel::Result<()>
where
    F: FnOnce(Connection) -> Fut,
    Fut: std::future::Future<Output = laravel::Result<()>>,
{
    let connection = live_connection()?;
    let outcome = AssertUnwindSafe(run(connection.clone())).catch_unwind().await;
    // The only session owns the TEMP fixture; close it before propagating errors or assertions.
    connection.close().await;
    match outcome {
        Ok(result) => result,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable loopback database"]
async fn key_groups_distinguish_null_missing_scalar_and_negation() -> laravel::Result<()> {
    with_postgres(|connection| async move {
        let cases = [
            (db::any(keys()), vec![1, 2]),
            (db::all(keys()), vec![1]),
            (!db::any(keys()), vec![3, 4, 5, 6, 7]),
            (!db::all(keys()), vec![2, 3, 4, 5, 6, 7]),
            (db::any(Vec::<Condition>::new()), vec![]),
            (db::all(Vec::<Condition>::new()), vec![1, 2, 3, 4, 5, 6, 7]),
            (!db::any(Vec::<Condition>::new()), vec![1, 2, 3, 4, 5, 6, 7]),
            (!db::all(Vec::<Condition>::new()), vec![]),
            (col("payload").is_null(), vec![4]),
            (col("payload").eq(Value::json(None::<i64>)), vec![5]),
            (col("payload->a").is_null(), vec![1, 3, 4, 5, 6, 7]),
            (col("payload->tags").json_contains("x"), vec![1, 2]),
            (!col("payload->tags").json_contains("x"), vec![3, 4, 5, 6, 7]),
        ];
        for (condition, expected) in cases {
            let query = scoped(&connection, condition).order_by("id");
            let ids = query.pluck::<i64>("id").await?;
            assert_eq!(ids, expected);
            assert_eq!(query.count().await?, u64::try_from(ids.len())?);
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable loopback database"]
async fn unknown_or_and_bound_text_preserve_the_outer_scope() -> laravel::Result<()> {
    with_postgres(|connection| async move {
        assert_eq!(
            connection.query("SELECT nullable <> $1 FROM composition_documents WHERE id = 1")
                .bind("never").scalar::<Option<bool>>().await?,
            Some(None)
        );
        // Without parentheses, the right arm admits the foreign row even though its left arm is UNKNOWN.
        assert_eq!(
            connection.query("SELECT count(*) FROM composition_documents WHERE scope_id = $1 AND nullable <> $2 OR id IN ($3, $4)")
                .bind(17_i64).bind("never").bind(1_i64).bind(8_i64).scalar::<i64>().await?,
            Some(5)
        );
        for (condition, expected) in [
            (col("nullable").ne("never"), vec![2, 5, 7]),
            (db::any([col("nullable").ne("never"), col("id").is_in([1_i64, 8_i64])]), vec![1, 2, 5, 7]),
            (col("label").eq(NEEDLE), vec![1]),
            (col("label").like("alpha"), vec![2, 3]),
            (col("label").like_case_sensitive("alpha"), vec![3]),
        ] {
            assert_eq!(scoped(&connection, condition).order_by("id").pluck::<i64>("id").await?, expected);
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable loopback database"]
async fn grouped_count_respects_having_and_page_without_mutating_the_original() -> laravel::Result<()> {
    with_postgres(|connection| async move {
        let grouped = scoped(
            &connection,
            db::any([col("payload->a").json_has_key(), col("nullable").ne("never")]),
        )
        .select([col("bucket")])
        .group_by(["bucket"])
        .order_by("bucket");
        assert_eq!(grouped.pluck::<String>("bucket").await?, ["a", "c", "d"]);
        assert_eq!(grouped.count().await?, 3);
        let having = grouped.clone().having(col("*").count().ge(2_i64));
        assert_eq!(having.pluck::<String>("bucket").await?, ["a"]);
        assert_eq!(having.count().await?, 1);
        let page = grouped.clone().limit(1).offset(1);
        assert_eq!(page.pluck::<String>("bucket").await?, ["c"]);
        assert_eq!(page.count().await?, 1);
        assert_eq!(grouped.count().await?, 3);
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable loopback database"]
async fn unguarded_array_length_reports_sqlstate_and_allows_the_next_query() -> laravel::Result<()> {
    with_postgres(|connection| async move {
        let backend_pid_before = connection
            .query("SELECT pg_backend_pid()")
            .scalar::<i32>()
            .await?
            .ok_or_else(|| laravel::Error::msg("expected a PostgreSQL backend PID"))?;
        let error = connection
            .table("composition_documents")
            .filter(col("id").eq(1_i64))
            .value::<i64>(col("payload").json_length())
            .await
            .expect_err("object is not an array");
        let Some(DatabaseError::Database(server)) = error.downcast_ref::<DatabaseError>() else {
            return Err(laravel::Error::msg("expected a structured database error"));
        };
        assert_eq!(server.code.as_deref(), Some("22023"));
        assert_eq!(connection.table("composition_documents").count().await?, 8);
        let backend_pid_after = connection
            .query("SELECT pg_backend_pid()")
            .scalar::<i32>()
            .await?
            .ok_or_else(|| laravel::Error::msg("expected a PostgreSQL backend PID"))?;
        assert_eq!(
            backend_pid_after, backend_pid_before,
            "SQLSTATE recovery must retain the same backend session"
        );
        Ok(())
    })
    .await
}

#[derive(Debug, PartialEq)]
struct MacAddress([u8; 6]);

impl Decode for MacAddress {
    fn decode(row: &Row, index: usize) -> laravel::Result<Self> {
        let column = row.raw(index)?;
        if column.type_name != "macaddr" {
            return Err(laravel::Error::msg("expected a macaddr column"));
        }
        Ok(Self(column.bytes.try_into()?))
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable loopback database"]
async fn physical_decode_keeps_type_identity_nullability_and_strict_bytes() -> laravel::Result<()> {
    with_postgres(|connection| async move {
        let row = connection.query("SELECT '08:00:2b:01:02:03'::macaddr AS address, NULL::macaddr AS absent, '08:00:2b:01:02:03'::text AS text")
            .select_one().await?.expect("one literal row");
        assert_eq!(row.raw("address")?.type_name, "macaddr");
        assert_eq!(row.try_get::<MacAddress>("address")?, MacAddress([8, 0, 43, 1, 2, 3]));
        assert_eq!(row.try_get::<Option<MacAddress>>("absent")?, None);
        assert!(row.try_get::<MacAddress>("absent").is_err());
        assert!(row.try_get::<MacAddress>("text").is_err());
        assert!(row.try_get::<Vec<u8>>("address").is_err());
        assert!(row.raw("absent").is_err());
        assert!(row.raw("missing").is_err());
        assert!(row.raw(3_usize).is_err());
        Ok(())
    })
    .await
}
