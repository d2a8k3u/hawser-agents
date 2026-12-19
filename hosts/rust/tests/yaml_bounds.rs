use hawser_agents_core::protocol::ErrorKind;
use hawser_agents_core::yaml;
use hawser_agents_host_rust::{CountingAllocator, yaml_bombs};

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator::new();

const PEAK_LIVE_BYTES_BUDGET: usize = 8 * 1024 * 1024;

#[test]
fn yaml_bombs_fail_fast_without_expanding() {
    for bomb in yaml_bombs() {
        let live_before = ALLOCATOR.live();
        ALLOCATOR.restart_peak();

        let error = yaml::parse(&bomb.text).expect_err(bomb.case);

        let peak_live = ALLOCATOR.peak_live() - live_before;
        assert_eq!(error.kind, ErrorKind::InvalidInput, "{}", bomb.case);
        assert!(
            error.message.ends_with(bomb.refusal),
            "{}: {}",
            bomb.case,
            error.message
        );
        assert!(
            peak_live <= PEAK_LIVE_BYTES_BUDGET,
            "{}: {peak_live} bytes peak live",
            bomb.case
        );
    }
}
