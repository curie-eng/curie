//! Which store holds a local stack's agent bundles.
//!
//! The local stack keeps bundles on a plain filesystem volume by default, so it
//! runs without RustFS. Older releases kept them in RustFS, and the database
//! only records a bundle's key. Such a stack therefore stays on RustFS:
//! switching it to the empty filesystem volume would leave every deployed
//! agent without its bundle.
//!
//! The answer is read from the volumes on each run and stored nowhere, so
//! `local up`, `local rebuild` and `local comms` always agree, and
//! `local down --wipe` resets it.

use anyhow::{Context, Result};

use crate::exit::CliError;
use crate::local_stack_keys::{probe_volume, VolumeProbe};
use crate::ops::{plain, run_capture, OpsCommand};

/// Compose interpolation variable that selects the store: `filesystem` or `s3`.
pub const OBJECT_STORE_ENV: &str = "CURIE_OBJECT_STORE";
/// The value of [`OBJECT_STORE_ENV`] that keeps bundles in RustFS.
pub const S3: &str = "s3";
/// The compose profile that starts RustFS and its buckets and nothing else.
pub const STORAGE_PROFILE: &str = "storage";
/// The image the stack runs RustFS on. Must equal `compose.dev.yaml`.
const RUSTFS_IMAGE: &str = "rustfs/rustfs:1.0.0-beta.12";

/// Prints `s3` when RustFS holds a bundle and the filesystem store holds none.
/// RustFS keeps each object as files under `/data/<bucket>/<key>/`.
/// A folder that cannot be read ends the script with an error, never with an answer.
const READ_STORES: &str = r#"set -e
first() { if [ -d "$1" ]; then find "$1" -type f ! -name '.tmp-*' -print -quit; fi; }
new=$(first /bundles/curie-bundles)
old=$(first /data/curie-bundles)
if [ -z "$new" ] && [ -n "$old" ]; then echo s3; fi"#;

/// The compose env that puts the api and the worker on RustFS. Nothing when the
/// stack does not use it, so compose's filesystem default stands.
pub fn compose_env(rustfs_bundles: bool) -> Option<(String, String)> {
    rustfs_bundles.then(|| (OBJECT_STORE_ENV.to_string(), S3.to_string()))
}

/// The `docker run` that reads both volumes, read only and without a network.
/// `bundles_volume` is absent until the filesystem store was first used.
fn read_stores_command(
    rustfs_volume: &str,
    bundles_volume: Option<&str>,
    dry_run: bool,
) -> OpsCommand {
    let mut args = vec![plain("run"), plain("--rm")];
    if dry_run {
        args.push(plain("--pull=never"));
    }
    args.extend([
        plain("--network"),
        plain("none"),
        plain("--user"),
        plain("0"),
        plain("-v"),
        plain(format!("{rustfs_volume}:/data:ro")),
    ]);
    if let Some(volume) = bundles_volume {
        args.extend([plain("-v"), plain(format!("{volume}:/bundles:ro"))]);
    }
    args.extend([
        plain("--entrypoint"),
        plain("/bin/sh"),
        plain(RUSTFS_IMAGE),
        plain("-c"),
        plain(READ_STORES),
    ]);
    OpsCommand::new("docker", args)
}

async fn rustfs_holds_the_only_bundles(project: &str, dry_run: bool) -> Result<bool> {
    let rustfs_volume = format!("{project}_rustfs_data");
    match probe_volume(&rustfs_volume).await {
        VolumeProbe::Absent => return Ok(false),
        VolumeProbe::Exists => {}
        VolumeProbe::Unknown => anyhow::bail!("docker did not answer for volume {rustfs_volume}"),
    }
    let bundles_volume = format!("{project}_curie_bundles");
    // A mount of a missing volume would create it outside compose.
    let bundles_volume = match probe_volume(&bundles_volume).await {
        VolumeProbe::Absent => None,
        VolumeProbe::Exists => Some(bundles_volume),
        VolumeProbe::Unknown => anyhow::bail!("docker did not answer for volume {bundles_volume}"),
    };
    let command = read_stores_command(&rustfs_volume, bundles_volume.as_deref(), dry_run);
    let (ok, stdout, stderr) = run_capture(&command)
        .await
        .context("reading the bundle volumes")?;
    if !ok {
        anyhow::bail!("reading the bundle volumes failed: {}", stderr.trim());
    }
    Ok(stdout.trim() == S3)
}

/// Whether `project` keeps its bundles in RustFS: the operator's
/// `CURIE_OBJECT_STORE` when set, else whether an older release left the
/// stack's only bundles there. A failed read stops a real run, because a guess
/// could hide every deployed agent's bundle; a dry run notes it and plans the
/// default.
pub async fn uses_rustfs(project: &str, dry_run: bool) -> Result<bool> {
    if let Some(choice) = std::env::var(OBJECT_STORE_ENV)
        .ok()
        .filter(|value| !value.is_empty())
    {
        return Ok(choice == S3);
    }
    match rustfs_holds_the_only_bundles(project, dry_run).await {
        Err(error) if dry_run => {
            crate::ui::ui().note(&format!(
                "could not check where this stack keeps its agent bundles ({error:#}); the plan assumes the local filesystem store"
            ));
            Ok(false)
        }
        Err(error) => {
            let fix = format!(
                "Check that Docker is running and can pull {RUSTFS_IMAGE}, then rerun. Or set {OBJECT_STORE_ENV}=s3 to keep the bundles an older release stored in RustFS"
            );
            Err(CliError::failure(format!(
                "could not check where this stack keeps its agent bundles: {error:#}. {fix}"
            ))
            .with_fix(fix)
            .into())
        }
        answer => answer,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_read_uses_the_image_and_bucket_the_stack_runs() {
        let compose =
            std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../compose.dev.yaml"))
                .unwrap();
        assert!(compose.contains(&format!("image: {RUSTFS_IMAGE}\n")));
        assert!(compose.contains("BUNDLE_BUCKET: curie-bundles\n"));
        assert!(compose.contains("- rustfs_data:/data\n"));
        assert!(compose.contains("- curie_bundles:/var/lib/curie/bundles\n"));
    }
}
