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
//! It fails only if the store lacks something amber requires: uploads in one
//! request and in parts, lookups, listings and reads that give back what was
//! sent. What amber copes with either way - tags that differ between calls,
//! `If-None-Match` ignored or refused - it prints as notes.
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
    // What the store does that amber copes with either way.
    let mut noted: Vec<String> = Vec::new();

    // Required: an upload in one request and one in parts of 8 MiB, each
    // looked up, listed and read back as it was sent.
    let big: Vec<u8> = (0..9 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let mut untagged = false;
    let mut refused = false;
    for (name, content) in [("small", &b"small"[..]), ("big", &big[..])] {
        let key = format!("{base}/{name}");
        let put = s3.upload(&[(key.clone(), file(name, content))], &quiet);
        let Put::Stored(tag) = put.unwrap().remove(0) else {
            panic!("{key} was taken before it was ever written");
        };
        if let Some(note) = s3.note() {
            refused = true;
            noted.push(note);
        }
        let (size, head_tag) = s3.head(&key).unwrap().expect("just uploaded");
        assert_eq!(
            size,
            content.len() as u64,
            "{name}: lookup gives another size"
        );
        let mut listed = Vec::new();
        s3.list(&format!("{base}/"), &mut |found| {
            listed.extend(found);
            Ok(())
        })
        .unwrap();
        let (_, listed_size, listed_tag) = listed
            .into_iter()
            .find(|(k, _, _)| *k == key)
            .unwrap_or_else(|| panic!("{name}: not listed"));
        assert_eq!(
            listed_size,
            content.len() as u64,
            "{name}: listed with another size"
        );
        let read = s3.digest(std::slice::from_ref(&key), &quiet).unwrap()[0];
        assert_eq!(
            read,
            Some(hash_file(&dir.path().join(name)).unwrap().0),
            "{name}: read back other content"
        );
        println!(
            "{name}: tag on upload {tag:?}, on lookup {head_tag:?}, in listing {listed_tag:?}"
        );
        if tag.is_none() || listed_tag.is_none() {
            untagged = true;
        } else if tag != listed_tag || head_tag != listed_tag {
            noted.push(format!(
                "{name}: the store gives an object different tags on upload, lookup and \
                 listing; the first fsck of the store reads each such object back once \
                 and keeps the listed tag"
            ));
        }
    }
    if untagged {
        noted.push(
            "the store gives no tags: fsck notices a replaced object by its size alone \
             (fsck --deep reads everything), and an interrupted download starts over"
                .into(),
        );
    }

    // Required: a taken name is found when asked about, and left alone.
    let key = format!("{base}/small");
    let again = s3
        .upload(&[(key.clone(), file("other", b"other"))], &quiet)
        .unwrap();
    assert_eq!(again, [Put::Exists], "a taken name was not found");
    let held = s3.digest(&[key], &quiet).unwrap()[0];
    assert_eq!(held, Some(hash_file(&dir.path().join("small")).unwrap().0));

    // Not required: many uploads to one free name at the same moment. Each
    // asks first and finds the name free; a store that honours
    // `If-None-Match: *` lets exactly one of them in.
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
    if let Some(note) = s3.note() {
        refused = true;
        noted.push(note);
    }
    let winners: Vec<usize> = (0..puts.len())
        .filter(|i| matches!(puts[*i], Put::Stored(_)))
        .collect();
    println!(
        "race: {} of {} uploads went in",
        winners.len(),
        racers.len()
    );
    assert!(!winners.is_empty(), "no upload to a free name went in");
    // Whatever the store does, the name holds one upload whole.
    let held = s3.digest(&[key], &quiet).unwrap()[0];
    assert!(
        winners
            .iter()
            .any(|w| held == Some(hash_file(&racers[*w].1).unwrap().0)),
        "the name holds none of the uploads that went in"
    );
    if winners.len() > 1 {
        noted.push(format!(
            "{}: two repositories uploading to the same new name at the same moment can \
             lose one upload, which fsck of the store notices by the tag",
            if refused {
                "uploads go without If-None-Match"
            } else {
                "the store ignores If-None-Match and writes over a name it holds"
            }
        ));
    }

    println!("\neverything amber requires works");
    if noted.is_empty() {
        println!("and the store honours If-None-Match and gives consistent tags");
    }
    for note in noted {
        println!("note: {note}");
    }
}
