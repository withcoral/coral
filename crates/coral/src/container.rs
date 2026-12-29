//! Prepare the image's writable state before the runtime opens it. A Run
//! Executor never enters this path, even when launched from the server image.

use std::{env, fs, io::Write as _, path::PathBuf};

use anyhow::{Context as _, Result, bail};
use tempfile::NamedTempFile;

#[expect(
    clippy::disallowed_methods,
    reason = "container bootstrap reads the volume location and supplied config once"
)]
pub(super) fn prepare() -> Result<()> {
    // All the state written by this process is private to the runtime uid.
    rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o077));
    let dir = PathBuf::from(env::var_os("CORAL_CONFIG_DIR").context("CORAL_CONFIG_DIR is unset")?);
    let supplied = env::var_os("CORAL_CONFIG").filter(|s| !s.is_empty());
    let writable = || {
        format!(
            "{} must be writable by uid {}. Run with '--user <uid>:0', set a Kubernetes fsGroup, or pre-chown the volume",
            dir.display(),
            rustix::process::getuid().as_raw()
        )
    };
    fs::create_dir_all(&dir).with_context(writable)?;
    // Check writability even on a restart that keeps the existing config.
    // The temporary file lives beside its destination for atomic publication.
    let mut staged = NamedTempFile::new_in(&dir).with_context(writable)?;
    let path = dir.join("config.toml");
    let existing = match path.symlink_metadata() {
        Ok(metadata) => Some(metadata),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    if let Some(config) = supplied {
        if existing.is_some_and(|metadata| !metadata.is_file()) {
            bail!(
                "CORAL_CONFIG is set but {} is not a regular file. Unset CORAL_CONFIG or remove it",
                path.display()
            );
        }
        staged.write_all(config.as_encoded_bytes())?;
        staged.persist(&path).with_context(writable)?;
        eprintln!(
            "coral-entrypoint: wrote {} from CORAL_CONFIG",
            path.display()
        );
    } else if existing.is_none() {
        staged.write_all(include_bytes!("container-starter.toml"))?;
        match staged.persist_noclobber(&path) {
            Ok(_) => eprintln!(
                "coral-entrypoint: wrote starter {} (sign-in off, loopback listeners)",
                path.display()
            ),
            Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
                eprintln!("coral-entrypoint: using existing {}", path.display());
            }
            Err(error) => return Err(error).with_context(writable),
        }
    } else {
        eprintln!("coral-entrypoint: using existing {}", path.display());
    }
    Ok(())
}
