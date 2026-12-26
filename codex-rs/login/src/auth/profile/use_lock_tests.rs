use super::acquire_profile_use;
use super::try_acquire_profile_removal;
use std::io;
use tempfile::tempdir;

#[test]
fn copied_descriptors_do_not_prolong_profile_use_or_removal() -> io::Result<()> {
    let home = tempdir()?;
    let profile = home.path();
    let user = acquire_profile_use(profile)?;
    let other = acquire_profile_use(profile)?;
    // A concurrent fork keeps a copy of the same open file description until exec.
    let inherited_use = user.file.try_clone()?;
    drop(user);
    assert!(try_acquire_profile_removal(profile)?.is_none());
    drop(other);

    let cleanup = try_acquire_profile_removal(profile)?
        .expect("duplicate login cleanup can start when the last real user leaves");
    let inherited_removal = cleanup.file.try_clone()?;
    assert!(try_acquire_profile_removal(profile)?.is_none());
    drop(cleanup);
    assert!(try_acquire_profile_removal(profile)?.is_some());
    drop((inherited_use, inherited_removal));
    Ok(())
}
