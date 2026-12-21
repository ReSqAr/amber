use amber_next::bucket::store_name;
use amber_next::credentials;
use amber_next::model::{Entry, Event, RelPath, RepoId};
use amber_next::ops::{self, Selector};
use amber_next::remote::{self, Remote, Spec};
use amber_next::repo::Repo;
use amber_next::scan::{Mode, State, scan};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use tempfile::TempDir;

/// Only a bucket's keys depend on whose remote it is.
const NOBODY: RepoId = RepoId([0; 16]);

fn init(name: &str) -> (TempDir, Repo) {
    let dir = TempDir::new().unwrap();
    let repo = Repo::init(dir.path(), name).unwrap();
    (dir, repo)
}

fn write(root: &Path, path: &str, content: &str) {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    // A file amber took in is read-only; writing a new version means
    // replacing it, as an editor would.
    let _ = fs::remove_file(&path);
    fs::write(path, content).unwrap();
}

fn add(repo: &Repo) -> u64 {
    let mut added = 0;
    scan(repo, Mode::Add, &mut |item| {
        added += u64::from(item.added);
        Ok(())
    })
    .unwrap();
    added
}

fn status(repo: &Repo) -> BTreeMap<String, State> {
    let mut states = BTreeMap::new();
    scan(repo, Mode::Status, &mut |item| {
        states.insert(String::from_utf8(item.path).unwrap(), item.state);
        Ok(())
    })
    .unwrap();
    states
}

/// The tracked files and their content, read from disk.
fn tree(repo: &Repo) -> BTreeMap<String, String> {
    status(repo)
        .into_iter()
        .filter(|(_, s)| *s == State::Ok)
        .map(|(p, _)| {
            let content = fs::read_to_string(repo.root().join(&p)).unwrap();
            (p, content)
        })
        .collect()
}

/// Every file under a directory and its content, but for amber's own.
fn tree_of(root: &Path) -> BTreeMap<String, String> {
    let mut found = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.ends_with(".amb") {
                // A store's own records, not its files.
            } else if path.is_dir() {
                stack.push(path);
            } else {
                let name = path.strip_prefix(root).unwrap().display().to_string();
                found.insert(name, fs::read_to_string(&path).unwrap());
            }
        }
    }
    found
}

/// What the repository says each path is, tombstones left out.
fn files(repo: &Repo) -> BTreeMap<RelPath, String> {
    repo.store
        .files(b"")
        .map(Result::unwrap)
        .filter_map(|(p, s)| s.blob.map(|b| (p, b.to_string())))
        .collect()
}

fn select(path: &str) -> Selector {
    Selector {
        path: path.as_bytes().to_vec(),
        dir: false,
    }
}

/// The paths each orphaned blob was last known by.
fn orphans(repo: &Repo) -> Vec<Vec<Vec<u8>>> {
    let mut found = Vec::new();
    ops::orphaned(repo, &mut |_, _, paths| {
        found.push(paths.to_vec());
        Ok(())
    })
    .unwrap();
    found
}

fn rm(repo: &Repo, path: &str) {
    assert!(!ops::rm(repo, &[select(path)], true).unwrap().failed);
}

fn serve_command(dir: &TempDir) -> Spec {
    Spec::Command(format!(
        "{} serve '{}'",
        env!("CARGO_BIN_EXE_amber-next"),
        dir.path().display()
    ))
}

#[test]
fn add_then_status_is_clean_and_hashes_nothing_twice() {
    let (dir, repo) = init("a");
    write(dir.path(), "one.txt", "one");
    write(dir.path(), "sub/two.txt", "two");
    write(dir.path(), "sub/copy-of-one.txt", "one");

    assert_eq!(status(&repo)["one.txt"], State::New);
    assert_eq!(add(&repo), 3);
    assert_eq!(add(&repo), 0);

    let states = status(&repo);
    assert_eq!(states.len(), 3);
    assert!(states.values().all(|s| *s == State::Ok));

    // Files with the same content share one blob.
    let blobs: std::collections::HashSet<_> = files(&repo).into_values().collect();
    assert_eq!(blobs.len(), 2);

    // Taken in means read-only.
    let meta = fs::metadata(dir.path().join("one.txt")).unwrap();
    assert!(meta.permissions().readonly());
}

#[test]
fn status_tells_the_users_edit_from_a_missing_file() {
    let (dir, repo) = init("a");
    write(dir.path(), "kept.txt", "kept");
    write(dir.path(), "edited.txt", "before");
    write(dir.path(), "deleted.txt", "deleted");
    add(&repo);

    write(dir.path(), "edited.txt", "after - and longer");
    fs::remove_file(dir.path().join("deleted.txt")).unwrap();
    write(dir.path(), "untracked.txt", "new");

    let states = status(&repo);
    assert_eq!(states["kept.txt"], State::Ok);
    assert_eq!(states["edited.txt"], State::Modified);
    assert_eq!(states["deleted.txt"], State::Missing { available: true });
    assert_eq!(states["untracked.txt"], State::New);

    // Materialising brings back what is missing and leaves the edit alone.
    remote::materialise(&repo).unwrap();
    let states = status(&repo);
    assert_eq!(states["deleted.txt"], State::Ok);
    assert_eq!(states["edited.txt"], State::Modified);
    assert_eq!(
        fs::read_to_string(dir.path().join("edited.txt")).unwrap(),
        "after - and longer"
    );
}

#[test]
fn a_name_need_not_be_utf8() {
    use std::os::unix::ffi::OsStrExt;
    let (dir, repo) = init("a");
    let name = std::ffi::OsStr::from_bytes(b"caf\xe9.txt");
    fs::write(dir.path().join(name), "latin-1").unwrap();
    assert_eq!(add(&repo), 1);
    assert!(files(&repo).contains_key(b"caf\xe9.txt".as_slice()));

    let (other_dir, other) = init("b");
    let mut remote = other;
    remote::push(&repo, &mut remote, &[]).unwrap();
    remote::materialise(&remote).unwrap();
    assert_eq!(
        fs::read(other_dir.path().join(name)).unwrap(),
        b"latin-1".to_vec()
    );
}

fn push_pull_roundtrip(connect: impl Fn(&TempDir) -> Box<dyn Remote>) {
    let (a_dir, a) = init("a");
    let (b_dir, b) = init("b");
    drop(b);
    write(a_dir.path(), "one.txt", "one");
    write(a_dir.path(), "dir/two.txt", "two");
    write(a_dir.path(), "dir/three.txt", "three");
    write(a_dir.path(), "dir-other/four.txt", "four");
    add(&a);

    // Only what is under `dir` - not `dir-other`, which merely starts alike.
    let mut remote = connect(&b_dir);
    let only = [b"dir".to_vec()];
    assert_eq!(remote::push(&a, remote.as_mut(), &only).unwrap(), 2);
    assert_eq!(remote::push(&a, remote.as_mut(), &only).unwrap(), 0);
    assert_eq!(remote::push(&a, remote.as_mut(), &[]).unwrap(), 2);
    drop(remote);

    let b = Repo::open(b_dir.path()).unwrap();
    assert_eq!(files(&a), files(&b));
    assert!(tree(&b).is_empty());
    remote::materialise(&b).unwrap();
    assert_eq!(tree(&a), tree(&b));

    // And back: b adds a file, a pulls it.
    write(b_dir.path(), "from-b.txt", "from b");
    add(&b);
    drop(b);
    let mut remote = connect(&b_dir);
    assert_eq!(remote::pull(&a, remote.as_mut(), &[]).unwrap(), 1);
    assert_eq!(
        fs::read_to_string(a_dir.path().join("from-b.txt")).unwrap(),
        "from b"
    );
    assert_eq!(status(&a)["from-b.txt"], State::Ok);
}

#[test]
fn push_and_pull_with_a_repository_on_this_machine() {
    push_pull_roundtrip(|dir| Box::new(Repo::open(dir.path()).unwrap()));
}

#[test]
fn push_and_pull_over_a_pipe() {
    push_pull_roundtrip(|dir| remote::connect(&serve_command(dir), "store", &NOBODY).unwrap());
}

#[test]
fn a_blob_that_is_not_what_it_claims_is_refused() {
    let (a_dir, a) = init("a");
    let (b_dir, b) = init("b");
    drop(b);
    write(a_dir.path(), "one.txt", "one");
    write(a_dir.path(), "two.txt", "two");
    add(&a);

    // Corrupt one blob behind amber's back, keeping its size.
    let blob = a.store.files(b"one.txt").next().unwrap().unwrap().1.blob;
    let blob_path = a.blob_path(&blob.unwrap());
    let mut permissions = fs::metadata(&blob_path).unwrap().permissions();
    #[allow(clippy::permissions_set_readonly_false)]
    permissions.set_readonly(false);
    fs::set_permissions(&blob_path, permissions).unwrap();
    fs::write(&blob_path, "eno").unwrap();

    let mut remote = remote::connect(&serve_command(&b_dir), "store", &NOBODY).unwrap();
    let error = remote::push(&a, remote.as_mut(), &[]).unwrap_err();
    assert!(
        format!("{error:#}").contains("failed to be verified"),
        "{error:#}"
    );
    drop(remote);

    // The good blob arrived and is recorded; the bad one is neither.
    let b = Repo::open(b_dir.path()).unwrap();
    let mut remote = Repo::open(b_dir.path());
    assert!(remote.is_err(), "a repository is opened once at a time");
    remote = Ok(b);
    let b = remote.unwrap();
    remote::materialise(&b).unwrap();
    let states = status(&b);
    assert_eq!(states["two.txt"], State::Ok);
    assert_eq!(states["one.txt"], State::Missing { available: false });
}

#[test]
fn a_newer_version_replaces_the_old_one_but_never_an_edit() {
    let (a_dir, a) = init("a");
    let (b_dir, b) = init("b");
    write(a_dir.path(), "safe.txt", "v1");
    write(a_dir.path(), "edited.txt", "v1 of edited");
    add(&a);
    let mut b = b;
    remote::push(&a, &mut b, &[]).unwrap();
    remote::materialise(&b).unwrap();

    // a moves both files on; b edits one of them in the meantime.
    for path in ["safe.txt", "edited.txt"] {
        rm(&a, path);
        write(a_dir.path(), path, &format!("v2 of {path}"));
    }
    add(&a);
    write(b_dir.path(), "edited.txt", "b's own work");

    remote::push(&a, &mut b, &[]).unwrap();
    remote::materialise(&b).unwrap();
    assert_eq!(
        fs::read_to_string(b_dir.path().join("safe.txt")).unwrap(),
        "v2 of safe.txt"
    );
    assert_eq!(
        fs::read_to_string(b_dir.path().join("edited.txt")).unwrap(),
        "b's own work"
    );
    assert_eq!(status(&b)["edited.txt"], State::Modified);
}

#[test]
fn a_removal_elsewhere_removes_the_file_here() {
    let (a_dir, a) = init("a");
    let (b_dir, mut b) = init("b");
    write(a_dir.path(), "gone.txt", "gone");
    write(a_dir.path(), "stays.txt", "stays");
    add(&a);
    remote::push(&a, &mut b, &[]).unwrap();
    remote::materialise(&b).unwrap();
    assert!(b_dir.path().join("gone.txt").exists());

    rm(&a, "gone.txt");
    remote::sync(&a, &mut b).unwrap();
    remote::materialise(&b).unwrap();
    assert!(!b_dir.path().join("gone.txt").exists());
    assert!(b_dir.path().join("stays.txt").exists());
}

/// The case that needs tombstones: `a` adds a file, `b` independently adds
/// and then removes a file of the same name. Whoever hears from `b` first has
/// nothing left to compare `a`'s older write against - unless the removal is
/// remembered.
#[test]
fn repositories_converge_whatever_order_they_hear_things_in() {
    let (a_dir, a) = init("a");
    let (b_dir, b) = init("b");
    let (_c_dir, c) = init("c");
    let (_d_dir, mut d) = init("d");
    let (mut a, mut b) = (a, b);

    write(a_dir.path(), "f.txt", "a's");
    add(&a);
    write(b_dir.path(), "f.txt", "b's");
    add(&b);
    rm(&b, "f.txt");

    remote::sync(&c, &mut b).unwrap();
    remote::sync(&c, &mut a).unwrap();
    remote::sync(&d, &mut a).unwrap();
    remote::sync(&d, &mut b).unwrap();

    assert_eq!(files(&c), files(&d));
    assert!(files(&c).is_empty(), "the removal is the latest write");

    // Once they have met, they hold exactly the same history.
    remote::sync(&c, &mut d).unwrap();
    assert_eq!(c.store.version_vector(), d.store.version_vector());
    assert!(files(&d).is_empty());
}

#[test]
fn equal_clocks_are_settled_the_same_way_everywhere() {
    let (_x_dir, x) = init("x");
    let (_y_dir, y) = init("y");
    let one = amber_next::model::RepoId([1; 16]);
    let two = amber_next::model::RepoId([2; 16]);
    let blob = |n: u8| Some(amber_next::model::BlobId([n; 32]));
    let entry = |origin, n| Entry {
        origin,
        seq: 1,
        hlc: 42,
        event: Event::File {
            path: b"f".to_vec(),
            blob: blob(n),
        },
    };

    x.store.apply(&[entry(one, 1)]).unwrap();
    x.store.apply(&[entry(two, 2)]).unwrap();
    y.store.apply(&[entry(two, 2)]).unwrap();
    y.store.apply(&[entry(one, 1)]).unwrap();
    assert_eq!(files(&x), files(&y));

    // Hearing the same thing again changes nothing; skipping ahead is refused.
    assert_eq!(x.store.apply(&[entry(one, 1)]).unwrap(), 0);
    let mut ahead = entry(one, 3);
    ahead.seq = 3;
    assert!(x.store.apply(&[ahead]).is_err());
}

#[test]
fn history_travels_through_a_repository_in_between() {
    let (a_dir, a) = init("a");
    let (_b_dir, mut b) = init("b");
    let (c_dir, c) = init("c");
    write(a_dir.path(), "one.txt", "one");
    add(&a);

    // a -> b, then b -> c: c never talks to a.
    remote::push(&a, &mut b, &[]).unwrap();
    remote::pull(&c, &mut b, &[]).unwrap();
    assert_eq!(
        fs::read_to_string(c_dir.path().join("one.txt")).unwrap(),
        "one"
    );

    // And everyone learns that c has it now.
    remote::sync(&a, &mut b).unwrap();
    let blob = a.store.files(b"").next().unwrap().unwrap().1.blob.unwrap();
    assert_eq!(a.store.holders(&blob).unwrap().len(), 3);
}

/// A store has no amber at the other end - just objects. Two repositories
/// that never meet exchange files and history through one.
#[test]
fn two_repositories_meet_through_a_store() {
    let (a_dir, a) = init("a");
    let (c_dir, c) = init("c");
    let store_dir = TempDir::new().unwrap();
    let spec = Spec::Dir(store_dir.path().join("store").display().to_string());

    write(a_dir.path(), "one.txt", "one");
    write(a_dir.path(), "dir/two.txt", "two");
    add(&a);

    let mut store = remote::connect(&spec, "store", &NOBODY).unwrap();
    assert_eq!(remote::push(&a, store.as_mut(), &[]).unwrap(), 2);
    assert_eq!(remote::push(&a, store.as_mut(), &[]).unwrap(), 0);
    drop(store);

    // The store is the files, under their names, readable without amber.
    let stored = store_dir.path().join("store");
    assert_eq!(fs::read_to_string(stored.join("one.txt")).unwrap(), "one");
    assert_eq!(
        fs::read_to_string(stored.join("dir/two.txt")).unwrap(),
        "two"
    );

    // A fresh connection reads everything back from the objects alone.
    let mut store = remote::connect(&spec, "store", &NOBODY).unwrap();
    assert_eq!(remote::pull(&c, store.as_mut(), &[]).unwrap(), 2);
    assert_eq!(tree(&a), tree(&c));

    // c removes a file and adds one; a hears of both through the store.
    rm(&c, "one.txt");
    write(c_dir.path(), "three.txt", "three");
    add(&c);
    remote::push(&c, store.as_mut(), &[]).unwrap();
    drop(store);

    let mut store = remote::connect(&spec, "store", &NOBODY).unwrap();
    assert_eq!(remote::pull(&a, store.as_mut(), &[]).unwrap(), 1);
    assert_eq!(tree(&a), tree(&c));
    assert!(!a_dir.path().join("one.txt").exists());

    // Everyone knows the store by the same id and that it holds all three.
    let id = store.info().unwrap().id;
    let blob = a.store.files(b"three.txt").next().unwrap().unwrap().1.blob;
    assert!(a.store.holders(&blob.unwrap()).unwrap().contains(&id));
}

#[test]
fn a_store_never_overwrites_and_never_moves_what_it_holds() {
    let (a_dir, a) = init("a");
    let (_c_dir, c) = init("c");
    let store_dir = TempDir::new().unwrap();
    let stored = store_dir.path().join("store");
    let spec = Spec::Dir(stored.display().to_string());
    let mut store = remote::connect(&spec, "store", &NOBODY).unwrap();

    write(a_dir.path(), "photo.tar.gz", "first");
    write(a_dir.path(), "keep.txt", "keep");
    add(&a);
    remote::push(&a, store.as_mut(), &[]).unwrap();

    // The path gets new content: the old upload stays, the new one goes
    // beside it.
    rm(&a, "photo.tar.gz");
    write(a_dir.path(), "photo.tar.gz", "second");
    add(&a);
    // And a file is renamed: nothing is uploaded for it.
    ops::mv(&a, &select("keep.txt"), &select("kept/renamed.txt")).unwrap();
    assert_eq!(remote::push(&a, store.as_mut(), &[]).unwrap(), 1);

    assert_eq!(
        fs::read_to_string(stored.join("photo.tar.gz")).unwrap(),
        "first"
    );
    let beside: Vec<String> = fs::read_dir(&stored)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("photo.") && n != "photo.tar.gz")
        .collect();
    assert_eq!(beside.len(), 1, "{beside:?}");
    assert!(beside[0].ends_with(".tar.gz"), "{beside:?}");
    assert_eq!(
        fs::read_to_string(stored.join(&beside[0])).unwrap(),
        "second"
    );
    assert!(stored.join("keep.txt").exists());
    assert!(!stored.join("kept").exists());

    // Someone else gets the current tree from wherever the blobs ended up.
    remote::pull(&c, store.as_mut(), &[]).unwrap();
    assert_eq!(tree(&a), tree(&c));
    assert_eq!(tree(&c)["kept/renamed.txt"], "keep");
    assert_eq!(tree(&c)["photo.tar.gz"], "second");
}

#[test]
fn a_name_someone_else_took_in_a_store_is_left_alone() {
    let (a_dir, a) = init("a");
    let (_c_dir, c) = init("c");
    let store_dir = TempDir::new().unwrap();
    let stored = store_dir.path().join("store");
    let spec = Spec::Dir(stored.display().to_string());
    let mut store = remote::connect(&spec, "store", &NOBODY).unwrap();

    // Before anything is recorded, one name is taken by other content - a
    // repository this one has not heard from, or a file put there by hand -
    // and one by this very content, as an upload cut short before it was
    // recorded would leave it.
    fs::write(stored.join("one.txt"), "not ours").unwrap();
    fs::write(stored.join("two.txt"), "two").unwrap();
    write(a_dir.path(), "one.txt", "one");
    write(a_dir.path(), "two.txt", "two");
    add(&a);
    assert_eq!(remote::push(&a, store.as_mut(), &[]).unwrap(), 2);

    assert_eq!(
        fs::read_to_string(stored.join("one.txt")).unwrap(),
        "not ours"
    );
    let objects = tree_of(&stored);
    let ours: Vec<_> = objects
        .iter()
        .filter(|(name, content)| name.starts_with("one.") && *content == "one")
        .collect();
    assert_eq!(ours.len(), 1, "{objects:?}");
    assert_eq!(objects["two.txt"], "two");
    assert!(
        !objects
            .keys()
            .any(|n| n.starts_with("two.") && n != "two.txt")
    );

    assert_eq!(store.verify(&a, true).unwrap(), (2, 0));
    remote::pull(&c, store.as_mut(), &[]).unwrap();
    assert_eq!(tree(&c), tree(&a));
}

#[test]
fn a_deep_check_of_a_store_reads_what_it_holds() {
    let (a_dir, a) = init("a");
    let store_dir = TempDir::new().unwrap();
    let stored = store_dir.path().join("store");
    let spec = Spec::Dir(stored.display().to_string());
    let mut store = remote::connect(&spec, "store", &NOBODY).unwrap();
    write(a_dir.path(), "one.txt", "one");
    write(a_dir.path(), "two.txt", "two");
    add(&a);
    remote::push(&a, store.as_mut(), &[]).unwrap();
    assert_eq!(store.verify(&a, true).unwrap(), (2, 0));

    // Same name, same size, other content: a listing cannot tell.
    fs::remove_file(stored.join("one.txt")).unwrap();
    fs::write(stored.join("one.txt"), "eno").unwrap();
    assert_eq!(store.verify(&a, false).unwrap(), (2, 0));
    assert_eq!(store.verify(&a, true).unwrap(), (2, 1));
    assert_eq!(store.verify(&a, true).unwrap(), (1, 0));
}

#[test]
fn names_a_store_cannot_hold_are_escaped() {
    assert_eq!(
        store_name("2019/Grüße 05.jpg".as_bytes()),
        "2019/-Gr-c3-bc-c3-9fe 05.jpg"
    );
    assert_eq!(store_name(b"-rf/x"), "--2drf/x");
    assert_eq!(store_name(b"caf\xe9.txt"), "-caf-e9.txt");
    assert_eq!(store_name(b".amb/id"), "-.amb/id");
    assert_eq!(store_name(b"a/.amb/id"), "a/.amb/id");
    assert_eq!(store_name(b"tab\there"), "-tab-09here");
    assert_eq!(store_name(b"_DSC1234 (1).JPG"), "_DSC1234 (1).JPG");
    assert_eq!(store_name(b"ends with dot."), "-ends with dot-2e");
    assert_eq!(store_name(b".."), "-.-2e");
}

#[test]
fn fsck_finds_what_was_lost_and_a_store_is_checked_by_listing() {
    let (a_dir, a) = init("a");
    let store_dir = TempDir::new().unwrap();
    let stored = store_dir.path().join("store");
    let mut store =
        remote::connect(&Spec::Dir(stored.display().to_string()), "store", &NOBODY).unwrap();
    write(a_dir.path(), "one.txt", "one");
    write(a_dir.path(), "two.txt", "two");
    add(&a);
    remote::push(&a, store.as_mut(), &[]).unwrap();
    assert_eq!(ops::fsck(&a).unwrap(), (2, 0));
    assert_eq!(store.verify(&a, false).unwrap(), (2, 0));

    // One blob rots in the repository, one object disappears from the store.
    let blob = a.store.files(b"one.txt").next().unwrap().unwrap().1.blob;
    let blob_path = a.blob_path(&blob.unwrap());
    let mut permissions = fs::metadata(&blob_path).unwrap().permissions();
    #[allow(clippy::permissions_set_readonly_false)]
    permissions.set_readonly(false);
    fs::set_permissions(&blob_path, permissions).unwrap();
    fs::write(&blob_path, "eno").unwrap();
    fs::remove_file(stored.join("two.txt")).unwrap();

    assert_eq!(ops::fsck(&a).unwrap(), (2, 1));
    assert_eq!(ops::fsck(&a).unwrap(), (1, 0));
    assert_eq!(store.verify(&a, false).unwrap(), (2, 1));

    // Each side can make the other whole again.
    fs::remove_file(a_dir.path().join("one.txt")).unwrap();
    assert_eq!(status(&a)["one.txt"], State::Missing { available: false });
    assert_eq!(remote::pull(&a, store.as_mut(), &[]).unwrap(), 1);
    assert_eq!(
        fs::read_to_string(a_dir.path().join("one.txt")).unwrap(),
        "one"
    );
    assert_eq!(remote::push(&a, store.as_mut(), &[]).unwrap(), 1);
    assert_eq!(store.verify(&a, false).unwrap(), (2, 0));
}

#[test]
fn moving_and_removing_files() {
    let (dir, a) = init("a");
    write(dir.path(), "album/one.txt", "one");
    write(dir.path(), "album/two.txt", "two");
    write(dir.path(), "album-2/three.txt", "three");
    add(&a);

    // A directory moves with everything under it - and only that.
    let moved = ops::mv(&a, &select("album"), &select("2019/album")).unwrap();
    assert_eq!((moved.files, moved.on_disk), (2, 2));
    assert!(dir.path().join("2019/album/one.txt").exists());
    assert!(dir.path().join("album-2/three.txt").exists());
    let states = status(&a);
    assert_eq!(states.len(), 3);
    assert!(states.values().all(|s| *s == State::Ok), "{states:?}");
    assert!(
        ops::mv(
            &a,
            &select("album-2/three.txt"),
            &select("2019/album/one.txt")
        )
        .is_err()
    );
    assert!(
        ops::mv(&a, &select("nowhere"), &select("somewhere"))
            .unwrap()
            .failed
    );

    // Removed without --hard, a file stays on disk as the user's own.
    assert!(orphans(&a).is_empty());
    ops::rm(&a, &[select("album-2")], false).unwrap();
    assert_eq!(status(&a)["album-2/three.txt"], State::New);
    assert_eq!(orphans(&a), [vec![b"album-2/three.txt".to_vec()]]);
    remote::materialise(&a).unwrap();
    assert!(dir.path().join("album-2/three.txt").exists());

    ops::rm(&a, &[select("2019")], true).unwrap();
    assert!(!dir.path().join("2019/album/one.txt").exists());
    assert!(files(&a).is_empty());
}

#[test]
fn keys_are_read_per_repository_and_remote_from_a_private_file() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("remotes.toml");
    let (mine, other) = (RepoId([7; 16]), RepoId([8; 16]));
    assert_eq!(credentials::read(&file, &mine, "offsite").unwrap(), None);

    let section = credentials::template(&mine, "offsite").replace("\"...\"", "\"x\"");
    let second = section
        .replace("offsite", "second one")
        .replace("region = \"x\"", "region = \"hel1\"");
    fs::write(&file, format!("{section}\n{second}")).unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
    let refused = credentials::read(&file, &mine, "offsite").unwrap_err();
    assert!(refused.to_string().contains("chmod 600"), "{refused}");

    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    let offsite = credentials::read(&file, &mine, "offsite").unwrap().unwrap();
    assert_eq!(offsite.secret_access_key, "x");
    assert_eq!(offsite.region, "x");
    let second = credentials::read(&file, &mine, "second one")
        .unwrap()
        .unwrap();
    assert_eq!(second.region, "hel1");
    assert_eq!(credentials::read(&file, &mine, "elsewhere").unwrap(), None);
    assert_eq!(credentials::read(&file, &other, "offsite").unwrap(), None);
    assert!(!format!("{offsite:?}").contains("secret_access_key"));

    // A section has to say everything: nothing is filled in from elsewhere.
    fs::write(&file, format!("[{mine}.offsite]\nregion = \"hel1\"\n")).unwrap();
    assert!(credentials::read(&file, &mine, "offsite").is_err());
}

#[test]
fn content_is_taken_from_an_old_copy_instead_of_being_transferred() {
    let (a_dir, mut a) = init("a");
    write(a_dir.path(), "2019/one.jpg", "first photo");
    write(a_dir.path(), "2019/two.jpg", "second photo, longer");
    write(a_dir.path(), "2019/copy of one.jpg", "first photo");
    write(a_dir.path(), "empty.txt", "");
    write(a_dir.path(), "only-in-a.jpg", "nowhere else to be found");
    add(&a);
    let (b_dir, b) = init("b");
    remote::sync(&b, &mut a).unwrap();
    let missing = |repo: &Repo| {
        let states = status(repo);
        states
            .values()
            .filter(|s| matches!(s, State::Missing { .. }))
            .count()
    };
    assert_eq!(missing(&b), 5);

    // An old copy of the collection: other names, other folders, an old
    // blob store, files nobody asked for.
    let old = TempDir::new().unwrap();
    write(old.path(), "Bilder/alt/IMG_1.jpg", "first photo");
    write(old.path(), ".amb/blobs/ab/cd/ef", "second photo, longer");
    write(old.path(), "Bilder/leer", "");
    write(
        old.path(),
        "Bilder/unrelated.jpg",
        "something else entirely!",
    );
    write(old.path(), "notes.txt", "of a size nothing missing has");
    let before = tree_of(old.path());

    let done = ops::assimilate(&b, old.path()).unwrap();
    assert_eq!((done.blobs, done.still_missing), (3, 1));
    // Only files whose size a missing blob has were read at all.
    assert_eq!((done.read, done.passed_over), (4, 1));
    assert_eq!(remote::materialise(&b).unwrap(), 4);
    assert_eq!(missing(&b), 1);
    let (ours, theirs) = (tree(&b), tree(&a));
    assert_eq!(ours.len(), 4);
    assert!(ours.iter().all(|(path, content)| theirs[path] == *content));
    assert_eq!(tree_of(old.path()), before, "the old copy is untouched");

    // The repositories agree on who holds what, and a second run reads
    // only the one file that is as long as what is still missing.
    remote::sync(&b, &mut a).unwrap();
    assert_eq!(a.store.version_vector(), b.store.version_vector());
    let again = ops::assimilate(&b, old.path()).unwrap();
    assert_eq!((again.blobs, again.read, again.still_missing), (0, 1, 1));
    assert!(ops::assimilate(&b, &b_dir.path().join(".amb")).is_err());
}
