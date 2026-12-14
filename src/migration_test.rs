use super::*;

#[tokio::test]
async fn upgrades_v0_1_database_and_removes_plaintext() {
    const LEGACY_SECRET: &str = "legacy-webhook-secret-to-remove-everywhere";
    const OLD_SECRET: &str = "removed-before-upgrade-webhook-secret";
    let dir = std::env::temp_dir().join(random_id("chainbell-migration"));
    std::fs::create_dir(&dir).unwrap();
    let file = dir.join("legacy.db");
    let path = file.to_str().unwrap();
    {
        let legacy = Connection::open(path).unwrap();
        legacy.execute_batch(include_str!("migrations/001_initial.sql")).unwrap();
        legacy.execute_batch(include_str!("../tests/fixtures/v0_1_data.sql")).unwrap();
        legacy.execute("UPDATE subscriptions SET secret=?1", [OLD_SECRET]).unwrap();
        legacy.execute("UPDATE subscriptions SET secret=?1", [LEGACY_SECRET]).unwrap();
        legacy.pragma_update(None, "journal_mode", "WAL").unwrap();
        // The final writes came from a v0.1 connection in WAL mode.
        legacy.execute("UPDATE chains SET updated_at=updated_at+1", []).unwrap();
    }

    let key = crate::secrets::Secrets::new(&[1; 32]).unwrap();
    let db = Db::open_with_secrets(path, key.clone()).unwrap();
    assert_eq!(db.meta_get("api_key").await.unwrap().as_deref(), Some("legacy-api-key"));
    assert_eq!(db.cursor("c").await.unwrap(), Some(serde_json::json!({"next":11})));
    let job = db.due_deliveries(1).await.unwrap().pop().unwrap();
    assert_eq!((job.id.as_str(), job.webhook_host.as_str(), job.secret.as_str()), ("dlv", "example.com", LEGACY_SECRET));

    for entry in std::fs::read_dir(&dir).unwrap() {
        let bytes = std::fs::read(entry.unwrap().path()).unwrap();
        for secret in [LEGACY_SECRET, OLD_SECRET] {
            assert!(!bytes.windows(secret.len()).any(|window| window == secret.as_bytes()));
        }
    }
    drop(db);
    assert!(Db::open_with_secrets(path, crate::secrets::Secrets::new(&[2; 32]).unwrap()).is_err());
    let db = Db::open_with_secrets(path, key).unwrap();
    assert_eq!(db.due_deliveries(1).await.unwrap()[0].secret, LEGACY_SECRET);
    assert_eq!(db.run(|c| Ok(c.query_row("SELECT GROUP_CONCAT(version, ',') FROM schema_version", [], |r| r.get::<_, String>(0))?)).await.unwrap(), "1,2,3");
    drop(db);
    std::fs::remove_file(file).unwrap();
    std::fs::remove_dir(dir).unwrap();
}
