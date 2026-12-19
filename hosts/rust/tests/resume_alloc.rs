use hawser_agents_core::Run;
use hawser_agents_host_rust::{CountingAllocator, resume_input, resume_journal};

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator::new();

const MAX_ALLOCATION_RATIO_64_TO_32: f64 = 2.2;

fn allocated_by_resume(input: &[u8]) -> usize {
    let before = ALLOCATOR.allocated();
    let doc = Run::new().handle_json(input);
    let allocated = ALLOCATOR.allocated() - before;
    drop(doc);
    allocated
}

#[test]
fn resume_allocation_grows_linearly() {
    let input_32 = resume_input(&resume_journal(32));
    let input_64 = resume_input(&resume_journal(64));

    let allocated_32 = allocated_by_resume(&input_32);
    let allocated_64 = allocated_by_resume(&input_64);
    let ratio = allocated_64 as f64 / allocated_32 as f64;

    println!("allocated T=32 {allocated_32}, T=64 {allocated_64}, ratio {ratio:.3}");
    assert!(
        ratio <= MAX_ALLOCATION_RATIO_64_TO_32,
        "allocated T=32 {allocated_32}, T=64 {allocated_64}, ratio {ratio:.3} exceeds {MAX_ALLOCATION_RATIO_64_TO_32}"
    );
}
