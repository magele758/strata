//! kNN must apply residual predicates before top-k. Inverted search must
//! match CJK runs and camelCase humps, and `search_any` is disjunctive.

use std::path::PathBuf;

use strata::{Config, Database, Error, ExecuteResult, Value};

fn dir(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("strata-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    path
}

fn cfg() -> Config {
    Config {
        buffer_pages: 256,
        columnar_flush_every: 10_000,
        password: None,
        lock_wait_ms: Some(2_000),
        max_connections: 8,
        group_commit_ms: 2,
    }
}

fn rows(result: ExecuteResult) -> Vec<Vec<Value>> {
    match result {
        ExecuteResult::Rows { rows, .. } => rows,
        ExecuteResult::Exec { message, .. } => panic!("expected rows, got {message}"),
    }
}

fn text(result: &ExecuteResult) -> String {
    result.to_text()
}

fn ids(db: &Database, sql: &str) -> Vec<i64> {
    let mut found = rows(db.execute(sql).unwrap())
        .into_iter()
        .map(|row| match row.as_slice() {
            [Value::Int(n)] => *n,
            other => panic!("expected one int column, got {other:?}"),
        })
        .collect::<Vec<_>>();
    found.sort();
    found
}

/// Nearest tenant-1 ids by L2 to `[1,0,0]`. y grows with id, so this is 0..5.
fn tenant1_topk() -> Vec<i64> {
    let mut ranked: Vec<(i64, f32)> = (0..500)
        .map(|id| {
            let y = (id as f32 + 1.0) * 0.01;
            let dist = ((0.0_f32 - 1.0).powi(2) + (y - 0.0).powi(2) + 0.0).sqrt();
            (id, dist)
        })
        .collect();
    ranked.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
    ranked.into_iter().take(5).map(|(id, _)| id).collect()
}

#[test]
fn knn_residual_filters_before_topk() {
    let path = dir("knn-residual");
    let db = Database::create(&path, cfg()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, tenant_id INT, body TEXT, v VECTOR(3))")
        .unwrap();

    let mut batch = String::new();
    for id in 0..1000i64 {
        if batch.is_empty() {
            batch.push_str("INSERT INTO t VALUES ");
        } else {
            batch.push(',');
        }
        if id < 500 {
            let y = (id as f32 + 1.0) * 0.01;
            batch.push_str(&format!("({id}, 1, 'x', '[0,{y},0]')"));
        } else {
            batch.push_str(&format!("({id}, 2, 'x', '[1,0,0]')"));
        }
        if id % 100 == 99 {
            db.execute(&batch).unwrap();
            batch.clear();
        }
    }

    db.execute("CREATE INDEX t_v ON t USING hnsw (v)").unwrap();
    db.execute("CREATE INDEX t_body ON t USING inverted (body)")
        .unwrap();

    let expected = tenant1_topk();
    assert_eq!(expected, vec![0, 1, 2, 3, 4]);

    let sql = "SELECT id, tenant_id FROM t WHERE tenant_id = 1 AND knn(v, '[1,0,0]', 5)";
    let got = rows(db.execute(sql).unwrap());
    assert_eq!(
        got.len(),
        5,
        "residual filter must leave five live neighbors"
    );
    let mut ids_found = Vec::new();
    for row in &got {
        match row.as_slice() {
            [Value::Int(id), Value::Int(tenant)] => {
                assert_eq!(*tenant, 1, "id {id} must be tenant 1");
                ids_found.push(*id);
            }
            other => panic!("expected id and tenant_id, got {other:?}"),
        }
    }
    ids_found.sort();
    assert_eq!(ids_found, expected);

    let plan = text(&db.execute(&format!("EXPLAIN {sql}")).unwrap());
    assert!(plan.contains("IndexScan"), "{plan}");
    assert!(plan.contains("Filter"), "{plan}");

    let err = db
        .execute("SELECT id FROM t WHERE knn(v, '[1,0,0]', 5) AND search(body, 'x')")
        .unwrap_err();
    assert!(matches!(err, Error::Plan(_)), "{err:?}");

    let _ = std::fs::remove_dir_all(&path);
}

#[test]
fn search_cjk_camel_and_any() {
    let path = dir("search-cjk");
    let db = Database::create(&path, cfg()).unwrap();
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, '负责人为张三')")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (2, 'export function timingSafeEqual')")
        .unwrap();
    db.execute("CREATE INDEX docs_body ON docs USING inverted (body)")
        .unwrap();

    assert_eq!(
        ids(&db, "SELECT id FROM docs WHERE search(body, '张三')"),
        vec![1]
    );
    assert_eq!(
        ids(&db, "SELECT id FROM docs WHERE search(body, 'timing')"),
        vec![2]
    );
    assert_eq!(
        ids(&db, "SELECT id FROM docs WHERE search(body, '!!!')"),
        Vec::<i64>::new()
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM docs WHERE search_any(body, 'timing nonexistent')"
        ),
        vec![2]
    );

    let _ = std::fs::remove_dir_all(&path);
}
