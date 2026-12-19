use pyo3::prelude::*;

#[pyclass(name = "Run")]
struct PyRun {
    run: hawser_agents_core::Run,
}

#[pymethods]
impl PyRun {
    #[new]
    fn new() -> Self {
        PyRun {
            run: hawser_agents_core::Run::new(),
        }
    }

    fn handle(&mut self, input: &str) -> String {
        self.run.handle_json(input.as_bytes())
    }
}

#[pyfunction]
fn call_json(input: &[u8]) -> String {
    hawser_agents_core::call_json(input)
}

#[pymodule]
#[pyo3(name = "_native")]
fn hawser_agents_native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PyRun>()?;
    module.add_function(wrap_pyfunction!(call_json, module)?)?;
    module.add(
        "PanicException",
        module.py().get_type::<pyo3::panic::PanicException>(),
    )
}
