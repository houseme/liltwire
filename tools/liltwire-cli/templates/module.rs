// liltwire:module __MODULE__
use liltwire_app::prelude::*;

/// Mount this module once its first route has been registered.
pub struct Feature;

impl Module for Feature {
    fn register(self, routes: &mut Routes) -> std::io::Result<()> {
        // liltwire:routes
        Ok(())
    }
}
