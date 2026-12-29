use coral_workspace::WorkspaceId;
use tonic::Status;

use super::status::invalid;

/// Parses canonical gRPC resource names before any domain call.
#[derive(Clone, Copy)]
pub(super) struct ResourcePath<'a>(&'a str);

impl<'a> ResourcePath<'a> {
    pub(super) const fn new(name: &'a str) -> Self {
        Self(name)
    }

    /// Parses `{collection}/{id}` with a single non-empty `id` segment.
    pub(super) fn root(self, collection: &str) -> Result<&'a str, Status> {
        let [found, id] = self.segments::<2>()?;
        if found != collection {
            return Err(invalid());
        }
        Ok(id)
    }

    /// Parses `workspaces/{workspace}`.
    pub(super) fn workspace(self) -> Result<WorkspaceId, Status> {
        let id = self.root("workspaces")?;
        WorkspaceId::parse(id).map_err(|_error| invalid())
    }

    /// Parses `workspaces/{workspace}/{collection}/{id}`.
    pub(super) fn in_workspace(self, collection: &str) -> Result<(WorkspaceId, &'a str), Status> {
        let [workspaces, workspace, found, id] = self.segments::<4>()?;
        if workspaces != "workspaces" || found != collection {
            return Err(invalid());
        }
        let workspace = WorkspaceId::parse(workspace).map_err(|_error| invalid())?;
        Ok((workspace, id))
    }

    /// Parses `workspaces/{workspace}/{collection}/{id}/{singleton}`.
    pub(super) fn singleton_in_workspace(
        self,
        collection: &str,
        singleton: &str,
    ) -> Result<(WorkspaceId, &'a str), Status> {
        let [workspaces, workspace, found, id, leaf] = self.segments::<5>()?;
        if workspaces != "workspaces" || found != collection || leaf != singleton {
            return Err(invalid());
        }
        let workspace = WorkspaceId::parse(workspace).map_err(|_error| invalid())?;
        Ok((workspace, id))
    }

    /// Parses `workspaces/{workspace}/{collection}/{parent_id}/{subcollection}/{child_id}`.
    pub(super) fn child_in_workspace(
        self,
        collection: &str,
        subcollection: &str,
    ) -> Result<(WorkspaceId, &'a str, &'a str), Status> {
        let [workspaces, workspace, found, parent_id, sub, child_id] = self.segments::<6>()?;
        if workspaces != "workspaces" || found != collection || sub != subcollection {
            return Err(invalid());
        }
        let workspace = WorkspaceId::parse(workspace).map_err(|_error| invalid())?;
        Ok((workspace, parent_id, child_id))
    }

    fn segments<const N: usize>(self) -> Result<[&'a str; N], Status> {
        if self.0.is_empty() {
            return Err(invalid());
        }
        let mut parts = self.0.split('/');
        let mut out = [""; N];
        for slot in &mut out {
            let Some(part) = parts.next() else {
                return Err(invalid());
            };
            if part.is_empty() {
                return Err(invalid());
            }
            *slot = part;
        }
        if parts.next().is_some() {
            return Err(invalid());
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::ResourcePath;
    use tonic::Code;

    const WORKSPACE: &str = "a0000000-0000-4000-8000-00000000000b";

    #[test]
    fn root_and_workspace_parse_exact_two_segment_names() {
        assert_eq!(
            ResourcePath::new("secretStores/vault")
                .root("secretStores")
                .unwrap(),
            "vault"
        );
        for bad in [
            "",
            "secretStores/",
            "secretStores//vault",
            "secretStores/vault/",
            "secretStores/vault/extra",
            "/secretStores/vault",
            "other/vault",
        ] {
            assert_eq!(
                ResourcePath::new(bad)
                    .root("secretStores")
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument,
                "{bad}"
            );
        }

        assert_eq!(
            ResourcePath::new(&format!("workspaces/{WORKSPACE}"))
                .workspace()
                .unwrap()
                .to_string(),
            WORKSPACE
        );
        for bad in [
            String::new(),
            format!("/workspaces/{WORKSPACE}"),
            format!("workspaces//{WORKSPACE}"),
            format!("workspaces/{WORKSPACE}/"),
            format!("workspaces/{WORKSPACE}/runs/run_1"),
            "workspaces/not-a-uuid".to_owned(),
            format!("workspaces/{}", WORKSPACE.to_uppercase()),
            format!("workspaces/{}", WORKSPACE.replace('-', "")),
            format!("workspace/{WORKSPACE}"),
            WORKSPACE.to_owned(),
        ] {
            assert_eq!(
                ResourcePath::new(&bad).workspace().unwrap_err().code(),
                Code::InvalidArgument,
                "{bad}"
            );
        }
    }

    #[test]
    fn workspace_scoped_paths_parse_only_canonical_forms() {
        let provider = format!("workspaces/{WORKSPACE}/providers/p1");
        let (ws, id) = ResourcePath::new(&provider)
            .in_workspace("providers")
            .unwrap();
        assert_eq!((ws.to_string().as_str(), id), (WORKSPACE, "p1"));

        for bad in [
            String::new(),
            format!("workspaces/{}/runs/run_1", WORKSPACE.to_uppercase()),
            format!("workspaces/{{{WORKSPACE}}}/runs/run_1"),
            format!("workspaces/{WORKSPACE}/runs/run_1/extra/path"),
            "runs/run_1".to_owned(),
            format!("workspaces/{WORKSPACE}/runs//run_1"),
            format!("/workspaces/{WORKSPACE}/runs/run_1"),
            format!("workspaces/{WORKSPACE}/runs/run_1/"),
            format!("workspaces//{WORKSPACE}/runs/run_1"),
            format!("workspaces/{WORKSPACE}//run_1"),
            format!("workspaces/{WORKSPACE}/runs/"),
            format!("workspaces/{WORKSPACE}/other/run_1"),
            format!("other/{WORKSPACE}/runs/run_1"),
        ] {
            assert_eq!(
                ResourcePath::new(&bad)
                    .in_workspace("runs")
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument,
                "{bad}"
            );
        }

        let registration = format!("workspaces/{WORKSPACE}/agents/a1/registration");
        let (ws, agent) = ResourcePath::new(&registration)
            .singleton_in_workspace("agents", "registration")
            .unwrap();
        assert_eq!((ws.to_string().as_str(), agent), (WORKSPACE, "a1"));

        let tool = format!("{provider}/tools/k1");
        let (ws, parent, child) = ResourcePath::new(&tool)
            .child_in_workspace("providers", "tools")
            .unwrap();
        assert_eq!(
            (ws.to_string().as_str(), parent, child),
            (WORKSPACE, "p1", "k1")
        );

        for bad in [
            format!("/{registration}"),
            format!("{registration}/"),
            format!("workspaces//{WORKSPACE}/agents/a1/registration"),
            format!("workspaces/{WORKSPACE}/agents//registration"),
            format!("workspaces/{WORKSPACE}/agents/a1//registration"),
            format!("workspaces/{WORKSPACE}/agents/a1/other"),
        ] {
            assert_eq!(
                ResourcePath::new(&bad)
                    .singleton_in_workspace("agents", "registration")
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument,
                "{bad}"
            );
        }

        for bad in [
            format!("/{tool}"),
            format!("{tool}/"),
            format!("{provider}/tools/"),
            format!("{provider}//tools/k1"),
            format!("{provider}/tools//k1"),
            format!("{provider}/other/k1"),
            format!("workspaces/{WORKSPACE}/other/p1/tools/k1"),
        ] {
            assert_eq!(
                ResourcePath::new(&bad)
                    .child_in_workspace("providers", "tools")
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument,
                "{bad}"
            );
        }
    }
}
