use hawser_agents_core::canonical;
use hawser_agents_host_rust::{CountingAllocator, HistorySetup};
use serde_json::Value;

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator::new();

const MAX_RUN_BYTES_PER_HISTORY_BYTE: usize = 2;

fn encoded_history_bytes(doc: &str) -> usize {
    let doc: Value = serde_json::from_str(doc).unwrap();
    let request = doc["ok"]["effects"][0]["request"].as_str().unwrap();
    let mut request: Value = serde_json::from_str(request).unwrap();
    canonical::encode(&request["messages"].take())
        .as_str()
        .len()
}

#[test]
fn run_live_bytes_at_most_twice_history() {
    let setup = HistorySetup::load();
    let baseline = ALLOCATOR.live();

    let mut run = setup.ready_run();
    let history_bytes = encoded_history_bytes(&run.handle_json(setup.last_tool_result()));
    let run_bytes = ALLOCATOR.live() - baseline;

    println!("run live bytes {run_bytes}, encoded history bytes {history_bytes}");
    assert!(
        run_bytes <= MAX_RUN_BYTES_PER_HISTORY_BYTE * history_bytes,
        "run live bytes {run_bytes} exceed {MAX_RUN_BYTES_PER_HISTORY_BYTE} x encoded history bytes {history_bytes}"
    );
    drop(run);
}
