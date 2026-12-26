//! Checkout identities are local to the producer. Git resolution belongs to
//! the caller. Only the resulting opaque key is persisted or exposed.
use std::path::Path;

/// Version of checkout identity and selection semantics in local usage.
pub const WORKTREE_ATTRIBUTION_VERSION: u32 = 1;
const PREFIX: &str = "worktree_";

/// Identify a validated checkout-specific Git administration directory.
/// A directory birth time survives commits and branch changes. Git can
/// recycle the same path and inode after removal, so neither suffices alone.
pub fn worktree_key(git_dir: &Path) -> Option<String> {
    let mut hash = blake3::Hasher::new();
    hash.update(b"codex-usage-worktree-v1\0");
    hash.update(git_dir.as_os_str().as_encoded_bytes());
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::AtFlags;
        use rustix::fs::CWD;
        use rustix::fs::StatxFlags;
        // std::fs::Metadata::created does not query statx on musl.
        let metadata = rustix::fs::statx(
            CWD,
            git_dir,
            AtFlags::SYMLINK_NOFOLLOW,
            StatxFlags::BASIC_STATS | StatxFlags::BTIME,
        )
        .ok()?;
        if metadata.stx_mask & StatxFlags::BTIME.bits() == 0
            || u32::from(metadata.stx_mode) & libc::S_IFMT != libc::S_IFDIR
        {
            return None;
        }
        hash.update(&metadata.stx_ino.to_le_bytes());
        hash.update(&metadata.stx_btime.tv_sec.to_le_bytes());
        hash.update(&metadata.stx_btime.tv_nsec.to_le_bytes());
    }
    #[cfg(not(target_os = "linux"))]
    {
        let metadata = std::fs::symlink_metadata(git_dir).ok()?;
        if !metadata.is_dir() {
            return None;
        }
        let created = metadata
            .created()
            .ok()?
            .duration_since(std::time::UNIX_EPOCH)
            .ok()?;
        hash.update(&created.as_nanos().to_le_bytes());
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            hash.update(&metadata.ino().to_le_bytes());
        }
    }
    Some(format!("{PREFIX}{}", hash.finalize().to_hex()))
}

/// Accept only the exact opaque wire representation. Never echo user paths.
pub fn valid_worktree_key(key: &str) -> bool {
    key.strip_prefix(PREFIX).is_some_and(|id| {
        id.len() == 2 * blake3::OUT_LEN
            && id
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    })
}
