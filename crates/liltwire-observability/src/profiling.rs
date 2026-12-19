//! Optional pprof sampling. Only the supported target combinations compile this module.
use pyroscope::{
    PyroscopeAgent,
    backend::{BackendConfig, PprofConfig, pprof_backend},
    pyroscope::{PyroscopeAgentBuilder, PyroscopeAgentRunning},
};
use std::io;

/// Owns the process-wide CPU sampling timer until the service guard stops it.
pub(super) struct Profiler(PyroscopeAgent<PyroscopeAgentRunning>);

impl Profiler {
    pub(super) fn start(service: &str, endpoint: &str, sample_rate: u32) -> io::Result<Self> {
        // pprof converts the frequency into a timer interval by integer division.
        if !(1..=1_000).contains(&sample_rate) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CPU sample rate must be in 1..=1000 Hz",
            ));
        }
        // Keep the uploaded profile's declared period consistent with the
        // frequency used by the process CPU timer.
        let agent = PyroscopeAgentBuilder::new(
            endpoint,
            service,
            sample_rate,
            "liltwire",
            env!("CARGO_PKG_VERSION"),
            pprof_backend(PprofConfig { sample_rate }, BackendConfig::default()),
        )
        .build()
        .and_then(PyroscopeAgent::start)
        .map_err(io::Error::other)?;
        Ok(Self(agent))
    }

    /// Stop sampling, enqueue the final CPU report and join the SDK threads.
    pub(super) fn shutdown(self) -> io::Result<()> {
        let ready = self.0.stop().map_err(io::Error::other)?;
        ready.shutdown();
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn rejects_invalid_frequency_before_starting_the_sampler() {
    for rate in [0, 1_001, u32::MAX] {
        assert!(matches!(
            Profiler::start("invalid", "http://127.0.0.1:0", rate),
            Err(error) if error.kind() == io::ErrorKind::InvalidInput
        ));
    }
}
