use napi::bindgen_prelude::Buffer;
use napi_derive::napi;

#[cfg(feature = "panic-probe")]
const PANIC_PROBE_INPUT: &str = "__panic__";

#[napi]
#[derive(Default)]
pub struct Run {
    run: hawser_agents_core::Run,
}

#[napi]
impl Run {
    #[napi(constructor, catch_unwind)]
    pub fn new() -> Self {
        Self::default()
    }

    #[napi(catch_unwind)]
    pub fn handle(&mut self, input: String) -> String {
        #[cfg(feature = "panic-probe")]
        if input == PANIC_PROBE_INPUT {
            panic!("panic probe input received");
        }
        self.run.handle_json(input.as_bytes())
    }
}

#[napi(catch_unwind)]
pub fn call_json(input: Buffer) -> String {
    hawser_agents_core::call_json(&input)
}
