//! What amber relies on from an S3 endpoint, checked against a real one.
//!
//! Ignored unless asked for. Point it at a repository and one of its S3
//! remotes; the keys are read from `remotes.toml` exactly as amber reads them:
//!
//! ```text
//! AMBER_PROBE_REPO=~/photos AMBER_PROBE_REMOTE=hetzner \
//!   cargo test --release -p amber-next --test s3_probe -- --ignored --nocapture
//! ```
//!
//! It writes a few small objects and one of 9 MB under `.amb/probe/<time>/`
//! in the store and leaves them there - amber deletes nothing.

use amber_next::objects::{Objects, Put, S3};
use amber_next::remote::Spec;
use amber_next::repo::{Repo, hash_file};
use std::fs;
use std::path::PathBuf;

fn store() -> S3 {
    let var = |name| std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"));
    let (path, remote) = (var("AMBER_PROBE_REPO"), var("AMBER_PROBE_REMOTE"));
    let repo = Repo::open(path.as_ref()).unwrap();
    let spec: Spec = repo
        .store
        .get_remote(&remote)
        .unwrap()
        .unwrap_or_else(|| panic!("{path} has no remote {remote}"));
    let Spec::S3(url) = spec else {
        panic!("{remote} is not an S3 remote");
    };
    let settings = amber_next::credentials::lookup(&repo.id(), &remote).unwrap();
    S3::new(&url, &settings).unwrap()
}

#[test]
#[ignore = "needs a real S3 endpoint: see the top of this file"]
fn what_amber_relies_on_from_this_store() {
    let mut s3 = store();
    let dir = tempfile::TempDir::new().unwrap();
    let base = format!(".amb/probe/{}", chrono::Utc::now().format("%Y%m%dT%H%M%S"));
    let file = |name: &str, content: &[u8]| -> PathBuf {
        let path = dir.path().join(name);
        fs::write(&path, content).unwrap();
        path
    };
    let quiet = |_| {};

    // An object is listed and looked up under the tag its upload was given,
    // whether it went up in one request or in parts.
    let big: Vec<u8> = (0..9 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    for (name, content) in [("small", &b"small"[..]), ("big", &big[..])] {
        let key = format!("{base}/{name}");
        let put = s3.upload(&[(key.clone(), file(name, content))], &quiet);
        let Put::Stored(tag) = put.unwrap().remove(0) else {
            panic!("{key} was taken before it was ever written");
        };
        let (size, head_tag) = s3.head(&key).unwrap().expect("just uploaded");
        assert_eq!(size, content.len() as u64);
        let mut listed = Vec::new();
        s3.list(&format!("{base}/"), &mut |found| {
            listed.extend(found);
            Ok(())
        })
        .unwrap();
        let listed_tag = listed.into_iter().find(|(k, _, _)| *k == key).unwrap().2;
        println!(
            "{name}: tag on upload {tag:?}, on lookup {head_tag:?}, in listing {listed_tag:?}"
        );
        if tag.is_none() {
            println!("  no tag: a replaced object is noticed by its size alone");
        } else {
            assert_eq!(tag, head_tag, "{name}: lookup gives another tag");
            assert_eq!(tag, listed_tag, "{name}: listing gives another tag");
        }
        let read = s3.digest(&[key], &quiet).unwrap()[0];
        assert_eq!(read, Some(hash_file(&dir.path().join(name)).unwrap().0));
    }

    // A taken name is never written over.
    let key = format!("{base}/small");
    let again = s3
        .upload(&[(key, file("other", b"other"))], &quiet)
        .unwrap();
    assert_eq!(again, [Put::Exists]);

    // Many uploads to one free name at the same moment: the store has to
    // let exactly one of them in.
    let key = format!("{base}/race");
    let racers: Vec<(String, PathBuf)> = (0..16)
        .map(|i| {
            (
                key.clone(),
                file(&format!("racer{i}"), format!("racer {i}").as_bytes()),
            )
        })
        .collect();
    let puts = s3.upload(&racers, &quiet).unwrap();
    let winners: Vec<usize> = (0..puts.len())
        .filter(|i| matches!(puts[*i], Put::Stored(_)))
        .collect();
    println!(
        "race: {} of {} uploads went in",
        winners.len(),
        racers.len()
    );
    assert_eq!(
        winners.len(),
        1,
        "the store wrote over a name it already held - it ignores If-None-Match, so two \
         repositories uploading to the same new name at the same moment can lose one \
         upload until fsck of the store notices"
    );
    let held = s3.digest(&[key], &quiet).unwrap()[0];
    assert_eq!(held, Some(hash_file(&racers[winners[0]].1).unwrap().0));
}
