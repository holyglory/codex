//! Preserve explicit read-only grants such as the running CLI's helper directory.
//! Only a scoped, initially empty root can implement a denial with a synthetic
//! directory. Anything backed by a host mount still requires the usual mask.

use super::FileSystemAccessMode;
use super::FileSystemPath;
use super::FileSystemSandboxPolicy;
use super::WritableRoot;
use super::path_to_string;
use codex_utils_absolute_path::AbsolutePathBuf;
use std::collections::BTreeSet;
use std::path::PathBuf;

pub(super) fn prepare_traversal(
    args: &mut Vec<String>,
    policy: &FileSystemSandboxPolicy,
    reads: &BTreeSet<PathBuf>,
    writes: &[WritableRoot],
    denied: &mut Vec<PathBuf>,
) {
    // Never infer grants from platform defaults, optional metadata, glob matches
    // or canonicalized aliases. Leave their original masks in place.
    if denied.is_empty()
        || policy
            .entries
            .iter()
            .any(|e| matches!(e.path, FileSystemPath::GlobPattern { .. }))
    {
        return;
    }
    let explicit = |access| {
        policy
            .entries
            .iter()
            .filter_map(|entry| {
                if entry.access == access
                    && !entry.skips_missing_path()
                    && let FileSystemPath::Path { path } = &entry.path
                {
                    return path.to_abs_path().ok().map(AbsolutePathBuf::into_path_buf);
                }
                None
            })
            .collect::<BTreeSet<_>>()
    };
    let allowed = explicit(FileSystemAccessMode::Read);
    let hidden = explicit(FileSystemAccessMode::Deny);
    denied.retain(|parent| {
        if !hidden.contains(parent)
            || parent.starts_with("/dev")
            || parent.starts_with("/proc")
            || reads.iter().any(|read| parent.starts_with(read))
            || writes.iter().any(|write| {
                parent.starts_with(write.root.as_path()) || write.root.as_path().starts_with(parent)
            })
            || !parent.is_dir()
            || parent.to_str().is_none()
        {
            return true;
        }
        let mut traversal = BTreeSet::new();
        for read in reads.iter().filter(|read| read.starts_with(parent)) {
            if !allowed.contains(read)
                || !read.is_dir()
                || read.to_str().is_none()
                || read.canonicalize().as_deref().ok() != Some(read.as_path())
            {
                return true;
            }
            traversal.extend(
                read.ancestors()
                    .skip(1)
                    .take_while(|p| p.starts_with(parent)),
            );
        }
        if traversal.is_empty() {
            return true;
        }
        // No host data is bound at or above this path. Create only empty,
        // execute-only parents before mounting the authorized children.
        // The enclosing tmpfs is sealed read-only after all scoped mounts.
        for directory in traversal {
            args.extend([
                "--perms".to_string(),
                "111".to_string(),
                "--dir".to_string(),
                path_to_string(directory),
            ]);
        }
        false
    });
}
