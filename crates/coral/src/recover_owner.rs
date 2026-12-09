//! `coral recover-owner <email>`: issues a one-time Credential Link for the
//! one enabled Organization Owner holding `<email>` on a Built-in Sign-in
//! deployment (ADR 0045).

/// `coral recover-owner`'s arguments.
#[derive(Debug, clap::Args)]
pub(crate) struct RecoverOwnerArgs {
    /// Email address of the Organization Owner to recover.
    email: String,
}

impl RecoverOwnerArgs {
    #[cfg(test)]
    pub(crate) fn email(&self) -> &str {
        &self.email
    }
}

/// Runs `coral recover-owner <email>` and prints the issued Credential Link
/// and its single-use, 7-day notice.
pub(crate) async fn run(
    args: &RecoverOwnerArgs,
    extensions: coral_app::Extensions,
) -> anyhow::Result<()> {
    let recovery = coral_app::OwnerRecovery::new().with_extensions(extensions);
    let issued = coral_app::recover_owner(&args.email, recovery).await?;
    println!("{}", issued.format_output().as_str());
    Ok(())
}
