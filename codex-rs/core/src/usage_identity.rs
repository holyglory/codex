use std::path::Path;

use sha1::Digest;
use sha1::Sha1;

/// Version of the opaque identity shared by linked worktrees.
pub const REPOSITORY_ID_FORMAT_VERSION: u32 = 3;

/// Linked worktrees share the validated Git common directory. Only its opaque
/// local identity enters usage facts; native paths and remotes stay out of them.
pub fn repository_id(cwd: &Path) -> Option<String> {
    checkout_identity(cwd).0
}

/// Return the repository ID and checkout key from a single validated Git lookup.
/// Only opaque local identifiers enter the journal. Branches, refs and directory
/// names do not appear in reports.
pub fn checkout_identity(cwd: &Path) -> (Option<String>, Option<String>) {
    let Some((identity, checkout)) = codex_git_utils::repository_and_checkout(cwd) else {
        return (None, None);
    };
    let digest = Sha1::digest(identity.common_dir.as_os_str().as_encoded_bytes());
    (
        Some(format!("repo_{digest:x}")),
        codex_usage::worktree_key(checkout.as_path()),
    )
}
