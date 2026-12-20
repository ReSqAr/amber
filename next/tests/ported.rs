//! The integration tests of the current amber, run against this binary.
//!
//! The scripts are not copied: they are read out of the original test files
//! in `../tests/`, so a case added or changed there is run here as it stands.
//! Each is a list of commands in a small language - `@repo amber ...` runs
//! the binary in a repository, the rest write files and check results.
//!
//! Three things are translated on the way, because the two programs reach
//! remotes differently:
//!
//! * an `rclone` remote becomes a `dir` store at the same place,
//! * an `ssh` remote becomes a `command` remote that serves the repository
//!   `start_ssh` was called for, over a pipe instead of a socket,
//! * `--path` is given as `-C`.
//!
//! Everything else - commands, flags, output, what ends up on disk - has to
//! match. The few lines that pin down something this implementation does
//! differently on purpose are listed in [`ADAPTED`], each with its reason.

use std::collections::{BTreeSet, HashMap};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

const SOURCES: &[(&str, &str)] = &[
    ("add", include_str!("../../tests/integration_add.rs")),
    ("config", include_str!("../../tests/integration_config.rs")),
    ("fs", include_str!("../../tests/integration_fs.rs")),
    (
        "fsck_local",
        include_str!("../../tests/integration_fsck_local.rs"),
    ),
    (
        "fsck_remote",
        include_str!("../../tests/integration_fsck_remote.rs"),
    ),
    (
        "missing",
        include_str!("../../tests/integration_missing.rs"),
    ),
    (
        "orphaned",
        include_str!("../../tests/integration_orphaned.rs"),
    ),
    (
        "remote_local",
        include_str!("../../tests/integration_remote_local.rs"),
    ),
    (
        "remote_rclone",
        include_str!("../../tests/integration_remote_rclone.rs"),
    ),
    (
        "remote_ssh",
        include_str!("../../tests/integration_remote_ssh.rs"),
    ),
    ("status", include_str!("../../tests/integration_status.rs")),
    ("sync", include_str!("../../tests/integration_sync.rs")),
    (
        "utf8_paths",
        include_str!("../../tests/integration_utf8_paths.rs"),
    ),
];

/// Lines of the original scripts that are replaced (or, with `None`,
/// dropped), and why.
/// (case, [(original line, its replacement)], why)
type Adapted = (
    &'static str,
    &'static [(&'static str, Option<&'static str>)],
    &'static str,
);

const ADAPTED: &[Adapted] = &[(
    "integration_test_rclone_fsck_local_no_files",
    &[
        (
            r#"assert_output_contains "skipped (blob missing) 45aea9fdc1ae70402a3d5cc314d6cc8070676a1bc9ffdd49dcbec58ecab7e928""#,
            Some(r#"assert_output_contains "checked 1 blobs""#),
        ),
        (
            r#"assert_output_contains "materialised 0 blobs and skipped 1 blobs""#,
            Some(r#"assert_output_contains "0 lost""#),
        ),
        (r#"assert_output_contains "no files to verify""#, None),
    ],
    "The old fsck of a store compares it with local copies, so a repository \
         holding none of the blobs has nothing to verify. Here a store is checked \
         against its listing, which needs no local copy: the blob is checked.",
)];

/// The script of every `async fn` in a test file.
fn scripts(source: &str) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut rest = source;
    while let Some(at) = rest.find("async fn ") {
        rest = &rest[at + "async fn ".len()..];
        let name = rest[..rest.find('(').expect("a signature")].to_string();
        let next = rest.find("async fn ").unwrap_or(rest.len());
        let body = &rest[..next];
        // r#"..."# or r##"..."##
        let open = body.find("r#").expect("a script");
        let hashes = body[open + 1..].chars().take_while(|c| *c == '#').count();
        let start = open + 1 + hashes + 1;
        let close = format!("\"{}", "#".repeat(hashes));
        let end = start + body[start..].find(&close).expect("the end of a script");
        let script = body[start..end]
            .replace("{nfc}", "caf\u{e9}.txt")
            .replace("{nfd}", "cafe\u{301}.txt");
        found.push((name, script));
    }
    found
}

fn script(file: &str, case: &str) -> String {
    let source = SOURCES.iter().find(|(f, _)| *f == file).expect("a file").1;
    let (_, mut script) = scripts(source)
        .into_iter()
        .find(|(name, _)| name == case)
        .unwrap_or_else(|| panic!("{case} is not in integration_{file}.rs"));
    for (name, lines, reason) in ADAPTED {
        if *name == case {
            println!("adapted: {reason}");
            for (old, new) in *lines {
                assert!(script.contains(old), "{case}: adapted line is gone: {old}");
                script = script.replace(old, new.unwrap_or(""));
            }
        }
    }
    script
}

/// Splits a line into words, honouring quotes and dropping a trailing comment.
fn tokens(line: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut token = String::new();
    let (mut single, mut double, mut quoted) = (false, false, false);
    for c in line.chars() {
        if c == '#' && !single && !double {
            break;
        }
        if c.is_whitespace() && !single && !double {
            if !token.is_empty() || quoted {
                tokens.push(std::mem::take(&mut token));
                quoted = false;
            }
        } else if c == '\'' && !double {
            single = !single;
            quoted = true;
        } else if c == '"' && !single {
            double = !double;
            quoted = true;
        } else {
            token.push(c);
        }
    }
    if !token.is_empty() || quoted {
        tokens.push(token);
    }
    tokens
}

fn reflinks_work() -> bool {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (dir.path().join("a"), dir.path().join("b"));
    std::fs::write(&a, "x").unwrap();
    reflink_copy::reflink(&a, &b).is_ok()
}

fn files_under(root: &Path) -> BTreeSet<PathBuf> {
    let mut files = BTreeSet::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_name().to_string_lossy().starts_with('.') {
                continue;
            }
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                files.insert(path.strip_prefix(root).unwrap().to_path_buf());
            }
        }
    }
    files
}

struct Env {
    root: PathBuf,
    /// Port given to `start_ssh` -> the repository served.
    served: HashMap<String, PathBuf>,
    output: String,
}

impl Env {
    fn dir(&self, repo: &str) -> PathBuf {
        let dir = self.root.join(repo);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Rewrites the arguments of the old binary into those of this one.
    fn translate(&self, args: &[String]) -> Vec<String> {
        let binary = env!("CARGO_BIN_EXE_amber-next");
        let root = self.root.to_string_lossy();
        let mut args: Vec<String> = args.iter().map(|a| a.replace("$ROOT", &root)).collect();
        if let Some(at) = args.iter().position(|a| a == "remote")
            && args.get(at + 1).is_some_and(|a| a == "add")
            && args.len() == at + 5
        {
            match args[at + 3].as_str() {
                "rclone" => {
                    let path = args[at + 4]
                        .strip_prefix(":local:")
                        .expect(":local:")
                        .to_string();
                    args[at + 3] = "dir".into();
                    args[at + 4] = format!("/{}", path.trim_start_matches('/'));
                }
                "ssh" => {
                    // user:password@localhost:port/
                    let port = args[at + 4].rsplit(':').next().unwrap();
                    let port = port.trim_end_matches('/').to_string();
                    let path = self.served.get(&port).expect("start_ssh came first");
                    args[at + 3] = "command".into();
                    args[at + 4] = format!("{binary} serve {}", path.display());
                }
                _ => {}
            }
        }
        args
    }

    fn amber(
        &mut self,
        repo: &str,
        subdir: Option<&str>,
        args: &[String],
        fails_with: Option<&str>,
    ) {
        let dir = self.dir(repo);
        let mut command = Command::new(env!("CARGO_BIN_EXE_amber-next"));
        match subdir {
            None => command.arg("-C").arg(&dir).current_dir(&self.root),
            Some(subdir) => command.current_dir(dir.join(subdir)),
        };
        let result = command.args(self.translate(args)).output().unwrap();
        self.output = format!(
            "{}{}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
        for line in self.output.lines() {
            println!("     > {line}");
        }
        match fails_with {
            None => assert!(result.status.success(), "amber unexpectedly failed"),
            Some(expected) => {
                assert!(!result.status.success(), "amber unexpectedly succeeded");
                assert!(
                    self.output.contains(expected),
                    "amber failed, but not with: {expected}"
                );
            }
        }
    }

    fn run(&mut self, line: &str) {
        let words = tokens(line.trim());
        let Some(first) = words.first() else { return };
        match first.as_str() {
            "assert_equal" => {
                let (left, right) = (self.root.join(&words[1]), self.root.join(&words[2]));
                let (l, r) = (files_under(&left), files_under(&right));
                assert_eq!(l, r, "the trees hold different files");
                for file in l {
                    let (a, b) = (
                        std::fs::read(left.join(&file)),
                        std::fs::read(right.join(&file)),
                    );
                    assert_eq!(a.unwrap(), b.unwrap(), "{} differs", file.display());
                }
            }
            "assert_output_contains" => {
                assert!(
                    self.output.contains(&words[1]),
                    "the output does not contain: {}",
                    words[1]
                );
            }
            target if target.starts_with('@') => {
                let (repo, subdir) = match target[1..].split_once('/') {
                    Some((repo, subdir)) => (repo, Some(subdir)),
                    None => (&target[1..], None),
                };
                let dir = self.dir(repo);
                let path = |i: usize| dir.join(&words[i]);
                match words[1].as_str() {
                    "amber" => self.amber(repo, subdir, &words[2..], None),
                    "expect" => {
                        assert_eq!(words[3], "amber");
                        self.amber(repo, subdir, &words[4..], Some(&words[2]));
                    }
                    "random_file" => {
                        let size: usize = words[3].parse().unwrap();
                        let seed = blake3::hash(line.as_bytes());
                        let mut bytes = Vec::with_capacity(size);
                        blake3::Hasher::new_keyed(seed.as_bytes())
                            .finalize_xof()
                            .fill({
                                bytes.resize(size, 0);
                                &mut bytes
                            });
                        std::fs::write(path(2), bytes).unwrap();
                    }
                    "write_file" => {
                        let path = path(2);
                        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                        if let Ok(meta) = std::fs::metadata(&path) {
                            let mut permissions = meta.permissions();
                            permissions.set_mode(permissions.mode() | 0o200);
                            std::fs::set_permissions(&path, permissions).unwrap();
                        }
                        std::fs::write(&path, &words[3]).unwrap();
                    }
                    "remove_file" => std::fs::remove_file(path(2)).unwrap(),
                    "assert_exists" => {
                        assert!(path(2).exists(), "{} does not exist", words[2]);
                        if let Some(expected) = words.get(3) {
                            let content = std::fs::read_to_string(path(2)).unwrap();
                            assert_eq!(&content, expected, "content of {}", words[2]);
                        }
                    }
                    "assert_does_not_exist" => {
                        assert!(!path(2).exists(), "{} exists", words[2]);
                    }
                    "assert_hardlinked" | "assert_not_hardlinked" => {
                        let ino = |i| std::fs::metadata(path(i)).unwrap().ino();
                        assert_eq!(ino(2) == ino(3), words[1] == "assert_hardlinked");
                    }
                    "start_ssh" => {
                        self.served.insert(words[2].clone(), dir);
                    }
                    "end_ssh" => {}
                    other => panic!("unknown command {other}"),
                }
            }
            other => panic!("unknown command {other}"),
        }
    }
}

fn run_script(script: &str) {
    let root = tempfile::tempdir().unwrap();
    let mut env = Env {
        root: root.path().canonicalize().unwrap(),
        served: HashMap::new(),
        output: String::new(),
    };
    for (number, line) in script.lines().enumerate() {
        println!("[{:2}] {}", number + 1, line.trim());
        env.run(line);
    }
}

/// Not one of the original cases: `assimilate` is new. Written in the same
/// language so that it goes through the command line like they do.
#[test]
fn assimilate_takes_content_from_an_old_copy() {
    run_script(
        r#"
        @a amber init a
        @a write_file 2019/one.jpg "first photo"
        @a write_file 2019/two.jpg "second photo, longer"
        @a write_file only-in-a.jpg "nowhere else to be found"
        @a amber add
        @b amber init b
        @b amber remote add a local $ROOT/a
        @b amber sync a
        @b amber missing
        assert_output_contains "detected 3 missing files"

        # an old copy, laid out differently, with an old blob store in it
        @old write_file Bilder/IMG_1.jpg "first photo"
        @old write_file .amb/blobs/ab/cd/ef "second photo, longer"
        @old write_file Bilder/unrelated.txt "x"

        @b amber assimilate $ROOT/old
        assert_output_contains "assimilated 2 blobs"
        assert_output_contains "1 blobs still missing"
        assert_output_contains "materialised 2 files"
        @b assert_exists 2019/one.jpg "first photo"
        @b assert_exists 2019/two.jpg "second photo, longer"
        @b assert_does_not_exist only-in-a.jpg
        @old assert_exists Bilder/IMG_1.jpg "first photo"
        @b amber missing
        assert_output_contains "missing only-in-a.jpg (exists in: a)"

        # the rest comes the usual way, and a knows what b found by itself
        @b amber pull a
        assert_output_contains "pulled 1 blobs"
        assert_equal a b
        @b expect "does not exist" amber assimilate $ROOT/nowhere
        "#,
    );
}

fn run_case(file: &str, case: &str) {
    if case.ends_with("ref_links") && !reflinks_work() {
        eprintln!("skipped: this filesystem has no reflinks");
        return;
    }
    run_script(&script(file, case));
}

macro_rules! cases {
    ($($file:ident :: $case:ident,)*) => {
        $(
            #[test]
            fn $case() {
                run_case(stringify!($file), stringify!($case));
            }
        )*

        /// A case added to the original tests has to be listed here too.
        #[test]
        fn every_original_case_is_run() {
            let listed: BTreeSet<String> =
                [$(stringify!($case)),*].iter().map(|s| s.to_string()).collect();
            let original: BTreeSet<String> = SOURCES
                .iter()
                .flat_map(|(_, source)| scripts(source))
                .map(|(name, _)| name)
                .collect();
            assert_eq!(listed, original);
        }
    };
}

cases! {
    add::integration_test_nested_dirs,
    config::integration_test_config_set_name,
    fs::integration_test_mv,
    fs::integration_test_mv_detect_changed_file,
    fs::integration_mv_dir_to_dir,
    fs::integration_mv_not_yet_pushed_file,
    fs::integration_mv_not_yet_pushed_dir,
    fs::integration_mv_destination_file_exists,
    fs::integration_mv_source_equals_destination,
    fs::integration_mv_recursive_dir_into_subdir_allowed,
    fs::integration_mv_trailing_slash_dir_hint,
    fs::integration_mv_dir,
    fs::integration_mv_file_into_dir_forbidden,
    fs::integration_mv_no_files_to_move,
    fs::integration_mv_protect_tracked_files,
    fs::integration_mv_protect_existing_files,
    fs::integration_test_rm,
    fs::integration_test_rm_soft,
    fs::integration_test_rm_not_existing_file,
    fs::integration_rm_dir_prefix,
    fs::integration_rm_db_only_file,
    fs::integration_rm_trailing_slash_dir_hint,
    fs::integration_rm_trailing_slash_dir_hint_in_db,
    fs::integration_rm_trailing_slash_dir_hint_in_db_conflict_file,
    fs::integration_rm_multi_input_partial_success,
    fs::integration_rm_overlapping_inputs_dir_and_child,
    fs::integration_rm_hard_keeps_modified_file,
    fs::integration_rm_hard_keeps_modified_file_within_dir,
    fs::integration_rm_hard_keeps_modified_file_after_status,
    fs::integration_rm_hard_keeps_modified_file_within_dir_after_status,
    fs::integration_rm_soft_dir,
    fs::integration_rm_push_sync_propagation,
    fs::integration_test_mv_changed_file_and_then_delete,
    fs::integration_test_rm_absolute_path,
    fs::integration_test_rm_from_subdirectory,
    fs::integration_test_rm_directory_from_subdirectory,
    fs::integration_test_mv_from_subdirectory,
    fs::integration_test_add_and_status_from_subdirectory,
    fs::integration_test_rm_cleans_up_its_staging_directory,
    fs::integration_test_mv_cleans_up_its_staging_directory,
    fsck_local::integration_test_fsck,
    fsck_local::integration_test_fsck_quarantine_behavior_with_hard_links,
    fsck_local::integration_test_fsck_quarantine_behavior_with_ref_links,
    fsck_local::integration_test_fsck_reports_a_blob_whose_file_is_gone,
    fsck_remote::integration_test_rclone_repo_fsck,
    fsck_remote::integration_test_rclone_repo_fsck_missing_file_detection,
    fsck_remote::integration_test_rclone_repo_fsck_corrupted_file_detection,
    fsck_remote::integration_test_rclone_repo_fsck_no_files,
    fsck_remote::integration_test_rclone_fsck_local_no_files,
    missing::integration_test_missing_files,
    missing::integration_test_missing_with_files,
    orphaned::integration_test_orphaned_blobs,
    remote_local::integration_test_two_repo_push_path_selector,
    remote_local::integration_test_two_repo_pull_path_selector,
    remote_local::integration_test_two_repo_sync_same_filename_pull_push,
    remote_local::integration_test_two_repo_sync_same_filename_push_pull,
    remote_local::integration_test_two_repo_missing,
    remote_local::integration_test_remote_add_refuses_unrelated_repositories,
    remote_local::integration_test_remote_add_refuses_emptied_unrelated_repository,
    remote_local::integration_test_remote_add_accepts_virgin_target,
    remote_local::integration_test_remote_add_accepts_virgin_local,
    remote_local::integration_test_remote_add_accepts_repositories_related_via_a_third,
    remote_rclone::integration_test_rclone_repo_pull_push,
    remote_rclone::integration_test_rclone_repo_pull_push_sync_via_exported_parquet_store,
    remote_rclone::integration_test_rclone_sync_via_exported_parquet_store_and_missing,
    remote_rclone::integration_test_rclone_push_uploads_a_shared_blob_once,
    remote_rclone::integration_test_rclone_push_keeps_a_blob_whose_name_is_reused_after_remove,
    remote_rclone::integration_test_rclone_push_keeps_a_blob_whose_name_is_reused_after_move,
    remote_rclone::integration_test_rclone_push_names_differing_in_case_apart,
    remote_rclone::integration_test_rclone_push_keeps_five_versions_under_one_name,
    remote_ssh::integration_test_ssh_connection_list,
    remote_ssh::integration_test_ssh_connection_sync,
    remote_ssh::integration_test_ssh_connection_pull,
    remote_ssh::integration_test_ssh_connection_push,
    remote_ssh::integration_test_ssh_remote_add_refuses_unrelated_repositories,
    status::integration_test_new_file_state,
    status::integration_test_altered_file,
    status::integration_test_outdated_file,
    status::integration_test_missing_file,
    status::integration_test_delete_synced_file,
    status::integration_test_two_repo_status_missing,
    status::integration_test_force_altered_file_hard_links,
    status::integration_test_force_altered_file_ref_links,
    sync::integration_test_two_repo_sync_pull_push,
    sync::integration_test_auto_restore_removed_file,
    sync::integration_test_three_repo_sync_resumes_per_repository,
    sync::integration_test_sync_keeps_unrecorded_edit_of_removed_file,
    sync::integration_test_sync_keeps_unrecorded_edit_of_moved_file,
    utf8_paths::integration_test_utf8_add_status_missing,
    utf8_paths::integration_test_utf8_local_push_pull,
    utf8_paths::integration_test_utf8_local_path_selector,
    utf8_paths::integration_test_utf8_mv_then_push,
    utf8_paths::integration_test_utf8_rclone_push_pull,
    utf8_paths::integration_test_utf8_rclone_missing_after_sync,
    utf8_paths::integration_test_utf8_nfc_and_nfd_names_stay_distinct,
    utf8_paths::integration_test_rclone_store_escapes_only_names_that_need_it,
    utf8_paths::integration_test_rclone_store_names_files_from_would_mangle,
    utf8_paths::integration_test_utf8_rclone_fsck,
    utf8_paths::integration_test_rclone_pull_after_rename,
    utf8_paths::integration_test_utf8_ssh_pull,
    utf8_paths::integration_test_utf8_ssh_push,
}
