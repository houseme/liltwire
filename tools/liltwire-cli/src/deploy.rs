//! Local deployment manifests for generated projects. All modes keep loopback sockets.
/// The all-mode project has both layouts on disk, but the container manifests
/// launch only the split pair because both layouts share a client port.
pub fn files(mode: &str) -> Vec<(&'static str, &'static str)> {
    let (compose, kubernetes) = if mode == "monolith" {
        (
            include_str!("../templates/deploy/compose.monolith.yaml"),
            include_str!("../templates/deploy/kubernetes.monolith.yaml"),
        )
    } else {
        (
            include_str!("../templates/deploy/compose.split.yaml"),
            include_str!("../templates/deploy/kubernetes.split.yaml"),
        )
    };
    vec![
        ("Dockerfile", include_str!("../templates/deploy/Dockerfile")),
        (
            ".dockerignore",
            include_str!("../templates/deploy/.dockerignore"),
        ),
        ("compose.yaml", compose),
        ("kubernetes.yaml", kubernetes),
        ("DEPLOY.md", include_str!("../templates/deploy/DEPLOY.md")),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn manifests_only_run_generated_binaries_inside_loopback() {
        for mode in ["monolith", "split", "all"] {
            let artifacts: BTreeMap<_, _> = files(mode).into_iter().collect();
            assert_eq!(artifacts.len(), 5);
            let compose = artifacts["compose.yaml"];
            let pod = artifacts["kubernetes.yaml"];
            assert!(compose.contains("network_mode: none"));
            assert!(compose.contains("read_only: true"));
            assert!(pod.contains("readOnly: true"));
            assert!(!compose.contains("ports:"));
            assert!(!pod.contains("hostNetwork:"));
            assert!(!pod.contains("kind: Service"));
            for manifest in [compose, pod] {
                for program in ["monolith", "gateway", "world"] {
                    let expected = (program == "monolith") == (mode == "monolith");
                    assert_eq!(
                        manifest.contains(&format!("command: [\"{program}\"]")),
                        expected
                    );
                }
                assert!(manifest.contains("127.0.0.1:17001/readyz"));
                assert_eq!(
                    manifest.contains("127.0.0.1:18001/readyz"),
                    mode != "monolith"
                );
            }
            assert_eq!(
                compose.contains("network_mode: \"service:game\""),
                mode != "monolith"
            );
        }
    }

    #[test]
    fn build_uses_allowlisted_sources_and_never_bakes_local_player_keys() {
        let artifacts: BTreeMap<_, _> = files("all").into_iter().collect();
        let dockerfile = artifacts["Dockerfile"];
        let ignore = artifacts[".dockerignore"];
        assert_eq!(ignore.lines().next(), Some("**"));
        for entry in [
            "!game.toml",
            "!rules.toml",
            "!Cargo.toml",
            "!Cargo.lock",
            "**/*.key",
            "**/docs",
            "**/.git",
            "**/target",
        ] {
            assert!(ignore.lines().any(|line| line == entry));
        }
        assert!(!dockerfile.contains("COPY ."));
        assert!(!dockerfile.contains("players.key"));
        for source in [
            "crates/*/examples/*.rs",
            "crates/*/src/*/*.rs",
            "crates/liltwire-adapters/src/online/leases.lua",
        ] {
            assert!(dockerfile.contains(source));
            assert!(artifacts["DEPLOY.md"].contains(source));
        }
        assert!(dockerfile.contains("COPY game.toml rules.toml ./"));
        assert!(dockerfile.contains("cargo build --locked --release"));
        assert!(dockerfile.contains(r#"--features "$GAME_FEATURES""#));
    }
}
