mod common;

use chainbell::{
    adapter::{ChainAdapter, evm::EvmAdapter},
    engine::tick,
    rpc::RpcClient,
};
use common::{Harness, Receiver};
use serde_json::json;
use std::{
    net::TcpListener,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};

struct Anvil(Child);

impl Drop for Anvil {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
#[ignore = "requires the Anvil executable; CI runs this test explicitly"]
async fn retracts_a_delivered_transfer_after_replacing_an_anvil_block() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let executable = std::env::var_os("ANVIL_BIN").unwrap_or_else(|| "anvil".into());
    let mut anvil = Anvil(
        Command::new(executable)
            .args(["--host", "127.0.0.1", "--port", &port.to_string(), "--silent", "--no-mining"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start Anvil"),
    );
    let rpc = RpcClient::new(vec![format!("http://127.0.0.1:{port}")]).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let accounts = loop {
        assert!(anvil.0.try_wait().unwrap().is_none(), "Anvil exited during startup");
        match tokio::time::timeout(Duration::from_secs(2), rpc.call("eth_accounts", json!([]))).await {
            Ok(Ok(accounts)) => break accounts,
            failure if tokio::time::Instant::now() >= deadline => panic!("Anvil on port {port} did not start: {failure:?}"),
            _ => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    };

    let adapter: Arc<dyn ChainAdapter> = Arc::new(EvmAdapter::new("anvil", rpc.clone(), 8, 32, 100));
    let h = Harness::start(vec![("anvil", adapter.clone())]).await;
    let (receiver, hook) = Receiver::start().await;
    let secret = "anvil-test-webhook-signing-secret";
    receiver.set_secret(secret);
    let id = h
        .subscribe(json!({
            "chain": "anvil", "kind": "native_transfer", "filter": {"to": accounts[1]},
            "webhook_url": hook, "secret": secret, "deliver_on": ["included", "confirmed"],
        }))
        .await;

    tick(&h.db, "anvil", adapter.as_ref()).await.unwrap();
    let snapshot = rpc.call("evm_snapshot", json!([])).await.unwrap();
    println!("anvil: snapshot taken before the first transfer");
    let tx = rpc.call("eth_sendTransaction", json!([{"from": accounts[0], "to": accounts[1], "value": "0x1"}])).await.unwrap();
    rpc.call("evm_mine", json!([])).await.unwrap();
    let receipt = rpc.call("eth_getTransactionReceipt", json!([tx])).await.unwrap();
    assert_eq!(receipt["status"], "0x1", "transfer was not mined: {receipt}");
    tick(&h.db, "anvil", adapter.as_ref()).await.unwrap();
    assert_eq!(h.deliverer.drain_once().await.unwrap(), 1);
    let included = receiver.bodies().pop().unwrap();
    assert_eq!(included["type"], "event.included");
    assert_eq!(included["event"]["tx_hash"], tx);
    println!("receiver: event.included   1 wei");

    assert_eq!(rpc.call("evm_revert", json!([snapshot])).await.unwrap(), true);
    println!("anvil: reverted the snapshot and mined a replacement transfer");
    let other_tx = rpc.call("eth_sendTransaction", json!([{"from": accounts[0], "to": accounts[1], "value": "0x2"}])).await.unwrap();
    rpc.call("evm_mine", json!([])).await.unwrap();
    assert_eq!(rpc.call("eth_getTransactionReceipt", json!([other_tx])).await.unwrap()["status"], "0x1");
    let replacement = rpc.call("eth_getBlockByNumber", json!(["latest", false])).await.unwrap();
    assert_ne!(replacement["hash"], included["event"]["block_hash"]);
    tick(&h.db, "anvil", adapter.as_ref()).await.unwrap();
    assert_eq!(h.deliverer.drain_once().await.unwrap(), 2);

    let bodies = receiver.bodies();
    let retracted = bodies.iter().find(|body| body["type"] == "event.reorged").unwrap();
    assert_eq!(retracted["subscription_id"], id);
    assert_eq!(retracted["event"]["id"], included["event"]["id"]);
    println!("receiver: event.reorged    1 wei");

    let replacement = bodies.iter().find(|body| body["type"] == "event.included" && body["event"]["tx_hash"] == other_tx).unwrap();
    assert_ne!(replacement["event"]["id"], included["event"]["id"]);
    assert_eq!(replacement["event"]["data"]["amount"], "2");
    println!("receiver: event.included   2 wei");

    rpc.call("anvil_mine", json!(["0x7"])).await.unwrap();
    tick(&h.db, "anvil", adapter.as_ref()).await.unwrap();
    assert_eq!(h.deliverer.drain_once().await.unwrap(), 1);
    let confirmed = receiver.bodies().pop().unwrap();
    assert_eq!(confirmed["type"], "event.confirmed");
    assert_eq!(confirmed["event"]["id"], replacement["event"]["id"]);
    assert_eq!(receiver.bad_signatures(), 0);
    println!("receiver: event.confirmed  2 wei");
    tick(&h.db, "anvil", adapter.as_ref()).await.unwrap();
    assert_eq!(h.deliverer.drain_once().await.unwrap(), 0);
}
