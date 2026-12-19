use crate::{Check, Observation};
pub struct Visibility;
impl Check for Visibility {
    fn check(&self, s: &Observation) -> Option<(u16, u16)> {
        (s.interacted && !s.target_visible).then_some((3, 100))
    }
}
