use crate::{Check, Observation};
/// Maximum server displacement per step in integer simulation units.
pub struct Movement(pub u32);
impl Check for Movement {
    fn check(&self, s: &Observation) -> Option<(u16, u16)> {
        let [x, y] = s.displacement.map(|v| u64::from(v.unsigned_abs()));
        (x * x + y * y > u64::from(self.0).pow(2)).then_some((1, 60))
    }
}
