use crate::{Check, Observation};
/// Maximum accepted input count within the server observation window.
pub struct Frequency(pub u32);
impl Check for Frequency {
    fn check(&self, s: &Observation) -> Option<(u16, u16)> {
        (s.inputs_in_window > self.0).then_some((2, 40))
    }
}
