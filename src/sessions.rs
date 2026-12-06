//! Past (already-ended) `omp` sessions for a repo, read from the on-disk
//! session log `omp` itself maintains.
//!
//! The layout is undocumented and observed empirically, so everything here
//! is defensive: a directory-name guess or a file this module cannot make
//! sense of is silently skipped, never trusted. Read-only, same spirit as
//! [`crate::repos`].

use serde::Serialize;
use std::io::BufRead;
use std::path::{Component, Path, PathBuf};

/// Bytes read from the start of a session file while looking for its title
/// and session record. Real records are a few hundred bytes each; this is a
/// generous ceiling against a corrupt or unexpectedly huge first line.
const HEAD_LIMIT: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEntry {
    pub session_id: String,
    pub title: String,
    pub updated_at_ms: i64,
}

/// `$PI_CODING_AGENT_DIR/sessions`, or `~/.omp/agent/sessions` if that env
/// var is unset or empty. `None` if neither resolves to anything (no `$HOME`
/// and no override) -- callers then simply have no sessions to offer.
pub fn default_root() -> Option<PathBuf> {
    match std::env::var("PI_CODING_AGENT_DIR") {
        Ok(dir) if !dir.is_empty() => return Some(PathBuf::from(dir).join("sessions")),
        _ => {}
    }
    dirs::home_dir().map(|h| h.join(".omp").join("agent").join("sessions"))
}

/// The directory name `omp` derives from a cwd under `$HOME`: the path
/// relative to `$HOME` with each separator replaced by `-` and a leading `-`
/// (e.g. under `$HOME` = `/Users/yukimemi`, `/Users/yukimemi/src/x` ->
/// `-src-x`, and `$HOME` itself -> `-`). Only ever called once `repo_path`
/// is confirmed to start with `home`; there is no confirmed rule for a cwd
/// outside `$HOME` (see [`list`]).
fn sanitize_cwd(home: &Path, cwd: &Path) -> String {
    let rel = cwd.strip_prefix(home).unwrap_or(cwd);
    let mut out = String::from("-");
    let mut first = true;
    for part in rel.components() {
        let Component::Normal(seg) = part else {
            continue;
        };
        if !first {
            out.push('-');
        }
        out.push_str(&seg.to_string_lossy());
        first = false;
    }
    out
}

/// Read just far enough into a session `.jsonl` file to find its `title`
/// record and its `session` record (id + cwd), in whatever order they
/// appear. `None` if no session record turns up within [`HEAD_LIMIT`].
fn read_head(path: &Path) -> Option<(Option<String>, String, String)> {
    let file = std::fs::File::open(path).ok()?;
    let mut reader = std::io::BufReader::new(file);
    let mut title = None;
    let mut record = None;
    let mut read = 0usize;
    let mut line = String::new();
    while read < HEAD_LIMIT {
        line.clear();
        let n = reader.read_line(&mut line).ok()?;
        if n == 0 {
            break;
        }
        read += n;
        let Ok(value) = serde_json::from_str::<serde_json::Value>(line.trim_end()) else {
            continue;
        };
        match value.get("type").and_then(|t| t.as_str()) {
            Some("title") => {
                if let Some(t) = value.get("title").and_then(|t| t.as_str()) {
                    title = Some(t.to_string());
                }
            }
            Some("session") => {
                let id = value.get("id").and_then(|i| i.as_str());
                let cwd = value.get("cwd").and_then(|c| c.as_str());
                if let (Some(id), Some(cwd)) = (id, cwd) {
                    record = Some((id.to_string(), cwd.to_string()));
                }
                break;
            }
            _ => {}
        }
    }
    let (id, cwd) = record?;
    Some((title, id, cwd))
}

/// Whether a session's own recorded `cwd` is the same checkout as
/// `repo_path`, canonicalizing both where possible so a trailing separator
/// or a symlink hop doesn't cause a false miss.
fn cwd_matches(repo_path: &Path, record_cwd: &str) -> bool {
    let candidate = Path::new(record_cwd);
    let canon = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
    canon(repo_path) == canon(candidate)
}

/// Resumable sessions for `repo_path`, newest first: every `.jsonl` file
/// belonging to it that has no held `.<name>.jsonl.lock.os` lock next to it,
/// whose filename-derived id and recorded `cwd` both match. A missing or
/// unreadable directory, or a file this module cannot parse, contributes
/// nothing rather than failing the whole list.
///
/// For a `repo_path` under `$HOME`, look in the home-relative directory and,
/// for temporary checkouts, OMP's `-tmp-…` alias. For a `repo_path` outside
/// `$HOME` (or with no `$HOME` resolved at all), there is
/// no general naming rule to derive that directory from, so every
/// project directory under `sessions_root` is scanned instead; this is still
/// safe because every candidate file is cross-checked against its own
/// recorded `cwd`, exactly as in the single-directory case, so a session
/// belonging to some other project is never picked up by mistake.
pub fn list(sessions_root: &Path, home: Option<&Path>, repo_path: &Path) -> Vec<SessionEntry> {
    let mut out = Vec::new();
    match home.filter(|h| repo_path.starts_with(h)) {
        Some(home) => {
            let dir = sessions_root.join(sanitize_cwd(home, repo_path));
            collect_dir(&dir, repo_path, &mut out);
            let temp = std::env::temp_dir();
            let suffix = if repo_path.starts_with(&temp) {
                Some(sanitize_cwd(&temp, repo_path))
            } else {
                temp.canonicalize()
                    .ok()
                    .zip(repo_path.canonicalize().ok())
                    .filter(|(temp, repo)| repo.starts_with(temp))
                    .map(|(temp, repo)| sanitize_cwd(&temp, &repo))
            };
            if let Some(suffix) = suffix {
                let alias = sessions_root.join(if suffix == "-" {
                    "-tmp".to_owned()
                } else {
                    format!("-tmp{suffix}")
                });
                if alias != dir {
                    collect_dir(&alias, repo_path, &mut out);
                }
            }
        }
        None => {
            if let Ok(entries) = std::fs::read_dir(sessions_root) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        collect_dir(&path, repo_path, &mut out);
                    }
                }
            }
        }
    }
    out.sort_by_key(|e| std::cmp::Reverse(e.updated_at_ms));
    out
}

/// Whether a live process holds the OS advisory lock `omp` takes on a
/// session (`.<name>.jsonl.lock.os`). The file's mere existence proves nothing:
/// `omp` leaves the 0-byte file behind when a process dies, so liveness is
/// decided by trying a non-blocking exclusive lock (flock / `LockFileEx`,
/// assuming `omp` uses the same lock family). Acquiring it means nobody holds
/// it; it is released at once and the file is never modified or removed.
///
/// A missing lock file is not held. Any other failure to open or lock it
/// errs on the side of "held" so a possibly-live session is never resumed.
fn lock_is_held(lock: &Path) -> bool {
    let file = match std::fs::File::open(lock) {
        Ok(f) => f,
        Err(e) => return e.kind() != std::io::ErrorKind::NotFound,
    };
    match file.try_lock() {
        Ok(()) => {
            let _ = file.unlock();
            false
        }
        Err(_) => true,
    }
}

/// A session file found in a project directory, not yet opened: everything
/// that comes from its name and metadata alone.
struct Candidate {
    dir: PathBuf,
    name: String,
    filename_id: String,
    updated_at_ms: i64,
}

/// Appends every `<timestamp>_<id>.jsonl` file in one project directory to
/// `out`. A missing/unreadable directory contributes nothing.
fn candidates(dir: &Path, only_id: Option<&str>, out: &mut Vec<Candidate>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        // Hidden files are either the lock markers themselves or not ours.
        if name.starts_with('.') {
            continue;
        }
        let Some(stem) = name.strip_suffix(".jsonl") else {
            continue;
        };
        let Some((_, filename_id)) = stem.split_once('_') else {
            continue;
        };
        if only_id.is_some_and(|id| id != filename_id) {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        let updated_at_ms = modified
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        out.push(Candidate {
            dir: dir.to_path_buf(),
            name: name.to_string(),
            filename_id: filename_id.to_string(),
            updated_at_ms,
        });
    }
}

/// Open a candidate: `None` while a live process holds it, or when its own
/// session record is missing or disagrees with its filename. Otherwise the
/// entry plus the `cwd` it recorded.
fn read_candidate(c: &Candidate) -> Option<(SessionEntry, String)> {
    if lock_is_held(&c.dir.join(format!(".{}.lock.os", c.name))) {
        return None; // A live process still owns this session.
    }
    let (title, record_id, record_cwd) = read_head(&c.dir.join(&c.name))?;
    if record_id != c.filename_id {
        return None;
    }
    let entry = SessionEntry {
        title: title.unwrap_or_else(|| record_id.clone()),
        session_id: record_id,
        updated_at_ms: c.updated_at_ms,
    };
    Some((entry, record_cwd))
}

/// Appends every resumable, cross-checked session in one project directory
/// to `out`. A missing/unreadable directory contributes nothing.
fn collect_dir(dir: &Path, repo_path: &Path, out: &mut Vec<SessionEntry>) {
    let mut found = Vec::new();
    candidates(dir, None, &mut found);
    out.extend(found.iter().filter_map(|c| {
        let (entry, cwd) = read_candidate(c)?;
        cwd_matches(repo_path, &cwd).then_some(entry)
    }));
}

/// A resumable session from any checkout, with the directory it ran in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PastSession {
    #[serde(flatten)]
    pub entry: SessionEntry,
    pub cwd: String,
}

/// Every project directory under `sessions_root`.
fn all_candidates(sessions_root: &Path, only_id: Option<&str>) -> Vec<Candidate> {
    let mut found = Vec::new();
    if let Ok(entries) = std::fs::read_dir(sessions_root) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                candidates(&path, only_id, &mut found);
            }
        }
    }
    found
}

/// The `limit` most recently updated resumable sessions across every
/// project directory, newest first. Unlike [`list`] nothing is matched
/// against a checkout: each session is taken at its own recorded `cwd`,
/// but only while that directory still exists, since `omp --cwd` into a
/// missing one cannot start. Files are ordered by mtime before any is
/// opened, so a long history costs `limit` reads, not one per file.
pub fn list_all(sessions_root: &Path, limit: usize) -> Vec<PastSession> {
    let mut found = all_candidates(sessions_root, None);
    found.sort_by_key(|c| std::cmp::Reverse(c.updated_at_ms));
    found.iter().filter_map(past_session).take(limit).collect()
}

/// The resumable session with this id, wherever it ran. Same eligibility as
/// [`list_all`]; re-checked on every call so a session that went live or
/// vanished since it was listed is not found.
pub fn find_past(sessions_root: &Path, session_id: &str) -> Option<PastSession> {
    all_candidates(sessions_root, Some(session_id))
        .iter()
        .find_map(past_session)
}

fn past_session(c: &Candidate) -> Option<PastSession> {
    let (entry, cwd) = read_candidate(c)?;
    Path::new(&cwd)
        .is_dir()
        .then_some(PastSession { entry, cwd })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime};

    fn write_session(
        dir: &Path,
        filename: &str,
        title: Option<&str>,
        id: &str,
        cwd: &Path,
        age_secs: u64,
    ) {
        std::fs::create_dir_all(dir).unwrap();
        let mut body = String::new();
        if let Some(title) = title {
            body.push_str(&format!(
                r#"{{"type":"title","v":1,"title":"{title}","source":"auto","updatedAt":"2026-01-01T00:00:00.000Z"}}"#
            ));
            body.push('\n');
        }
        body.push_str(&format!(
            r#"{{"type":"session","version":3,"id":"{id}","timestamp":"2026-01-01T00:00:00.000Z","cwd":{},"title":"x","titleSource":"auto"}}"#,
            serde_json::to_string(&cwd.display().to_string()).unwrap()
        ));
        body.push('\n');
        let path = dir.join(filename);
        std::fs::write(&path, body).unwrap();
        let mtime = SystemTime::now() - Duration::from_secs(age_secs);
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(mtime).unwrap();
    }

    #[test]
    fn sanitizes_a_home_relative_cwd() {
        let home = Path::new("/Users/yukimemi");
        assert_eq!(
            sanitize_cwd(home, Path::new("/Users/yukimemi/src/x/y")),
            "-src-x-y"
        );
        assert_eq!(sanitize_cwd(home, home), "-");
    }

    #[test]
    fn finds_omp_tmp_alias_for_a_checkout_under_home() {
        let temp = std::env::temp_dir();
        let t = tempfile::tempdir_in(&temp).unwrap();
        let repo = t.path().join("project");
        std::fs::create_dir_all(&repo).unwrap();
        let root = t.path().join("sessions");
        let name = format!(
            "-tmp-{}-project",
            t.path().file_name().unwrap().to_string_lossy()
        );
        let dir = root.join(name);
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_temporary.jsonl",
            None,
            "temporary",
            &repo,
            1,
        );
        let entries = list(&root, Some(&temp), &repo);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].session_id, "temporary");
    }

    #[test]
    fn finds_a_repo_outside_home_by_scanning_every_project_directory() {
        // The real directory name `omp` would use for a cwd outside `$HOME`
        // is not confirmed (see `list`'s doc comment), so this deliberately
        // uses a directory name that does *not* follow the home-relative
        // scheme at all, to prove the match comes from the recorded `cwd`
        // cross-check rather than from guessing that name.
        let t = tempfile::tempdir().unwrap();
        let home = t.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let repo = t.path().join("elsewhere").join("proj");
        std::fs::create_dir_all(&repo).unwrap();
        let root = t.path().join("sessions");
        let dir = root.join("whatever-omp-actually-calls-it");
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_outside.jsonl",
            Some("Outside home"),
            "outside",
            &repo,
            1,
        );
        let entries = list(&root, Some(&home), &repo);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].session_id, "outside");
    }

    /// Creates the 0-byte lock file and holds the OS lock on it for as long
    /// as the returned handle lives, like a running `omp` would.
    fn hold_lock(path: &Path) -> std::fs::File {
        std::fs::write(path, "").unwrap();
        let f = std::fs::File::open(path).unwrap();
        f.try_lock().unwrap();
        f
    }

    #[test]
    fn a_stale_lock_file_nobody_holds_keeps_the_session_listed() {
        let t = tempfile::tempdir().unwrap();
        let home = t.path().join("home");
        let repo = home.join("src").join("proj");
        std::fs::create_dir_all(&repo).unwrap();
        let root = t.path().join("sessions");
        let dir = root.join("-src-proj");
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_stale.jsonl",
            Some("Stale"),
            "stale",
            &repo,
            1,
        );
        let lock = dir.join(".2026-01-01T00-00-00-000Z_stale.jsonl.lock.os");
        std::fs::write(&lock, "").unwrap();
        let entries = list(&root, Some(&home), &repo);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].session_id, "stale");
        assert!(lock.exists(), "the lock file must be left alone");
        // Once held, the same session disappears; released, it returns.
        let held = hold_lock(&lock);
        assert!(list(&root, Some(&home), &repo).is_empty());
        drop(held);
        assert_eq!(list(&root, Some(&home), &repo).len(), 1);
    }

    #[test]
    fn scanning_every_project_directory_still_excludes_locked_and_mismatched() {
        let t = tempfile::tempdir().unwrap();
        let home = t.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let repo = t.path().join("elsewhere").join("proj");
        std::fs::create_dir_all(&repo).unwrap();
        let root = t.path().join("sessions");
        let dir = root.join("some-guess");
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_locked.jsonl",
            Some("Locked"),
            "locked",
            &repo,
            1,
        );
        let _held = hold_lock(&dir.join(".2026-01-01T00-00-00-000Z_locked.jsonl.lock.os"));
        let other = t.path().join("elsewhere").join("other");
        std::fs::create_dir_all(&other).unwrap();
        write_session(
            &root.join("another-guess"),
            "2026-01-02T00-00-00-000Z_other.jsonl",
            Some("Other repo"),
            "other",
            &other,
            1,
        );
        // No $HOME at all: every project directory must still be scanned.
        assert!(list(&root, None, &repo).is_empty());
    }

    #[test]
    fn lists_newest_first_and_skips_locked_and_mismatched() {
        let t = tempfile::tempdir().unwrap();
        let home = t.path().join("home");
        let repo = home.join("src").join("proj");
        std::fs::create_dir_all(&repo).unwrap();
        let root = t.path().join("sessions");
        let dir = root.join("-src-proj");

        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_older.jsonl",
            Some("Older one"),
            "older",
            &repo,
            120,
        );
        write_session(
            &dir,
            "2026-01-02T00-00-00-000Z_newer.jsonl",
            Some("Newer one"),
            "newer",
            &repo,
            10,
        );
        // Still open: a live lock file sits next to it.
        write_session(
            &dir,
            "2026-01-03T00-00-00-000Z_locked.jsonl",
            Some("Locked one"),
            "locked",
            &repo,
            1,
        );
        let _held = hold_lock(&dir.join(".2026-01-03T00-00-00-000Z_locked.jsonl.lock.os"));
        // Belongs to a different checkout under the same sanitized dir name.
        let other = home.join("other");
        std::fs::create_dir_all(&other).unwrap();
        write_session(
            &dir,
            "2026-01-04T00-00-00-000Z_other.jsonl",
            Some("Other repo"),
            "other",
            &other,
            5,
        );

        let entries = list(&root, Some(&home), &repo);
        assert_eq!(
            entries
                .iter()
                .map(|e| e.session_id.as_str())
                .collect::<Vec<_>>(),
            vec!["newer", "older"]
        );
        assert_eq!(entries[0].title, "Newer one");
    }

    #[test]
    fn missing_title_record_falls_back_to_the_filename_id() {
        let t = tempfile::tempdir().unwrap();
        let home = t.path().join("home");
        let repo = home.join("proj");
        std::fs::create_dir_all(&repo).unwrap();
        let root = t.path().join("sessions");
        let dir = root.join("-proj");
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_abc.jsonl",
            None,
            "abc",
            &repo,
            1,
        );
        let entries = list(&root, Some(&home), &repo);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].title, "abc");
    }

    #[test]
    fn missing_sessions_directory_is_an_empty_list_not_an_error() {
        let t = tempfile::tempdir().unwrap();
        let entries = list(&t.path().join("nope"), None, Path::new("/wherever"));
        assert!(entries.is_empty());
    }

    #[test]
    fn ignores_non_jsonl_and_hidden_files() {
        let t = tempfile::tempdir().unwrap();
        let home = t.path().join("home");
        let repo = home.join("proj");
        std::fs::create_dir_all(&repo).unwrap();
        let root = t.path().join("sessions");
        let dir = root.join("-proj");
        std::fs::create_dir_all(&dir).unwrap();
        // Companion file with no extension, as seen alongside real .jsonl files.
        std::fs::write(dir.join("2026-01-01T00-00-00-000Z_abc"), "").unwrap();
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_abc.jsonl",
            Some("Real one"),
            "abc",
            &repo,
            1,
        );
        let entries = list(&root, Some(&home), &repo);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].session_id, "abc");
    }

    #[test]
    fn list_all_spans_directories_newest_first_and_skips_live_and_vanished_cwds() {
        let t = tempfile::tempdir().unwrap();
        let a = t.path().join("a");
        let b = t.path().join("b");
        std::fs::create_dir_all(&a).unwrap();
        std::fs::create_dir_all(&b).unwrap();
        let gone = t.path().join("gone");
        let root = t.path().join("sessions");
        let (dir_a, dir_b) = (root.join("dir-a"), root.join("dir-b"));
        write_session(
            &dir_a,
            "2026-01-01T00-00-00-000Z_old.jsonl",
            Some("Old"),
            "old",
            &a,
            300,
        );
        write_session(
            &dir_b,
            "2026-01-02T00-00-00-000Z_new.jsonl",
            Some("New"),
            "new",
            &b,
            10,
        );
        write_session(
            &dir_b,
            "2026-01-03T00-00-00-000Z_live.jsonl",
            Some("Live"),
            "live",
            &b,
            1,
        );
        let _held = hold_lock(&dir_b.join(".2026-01-03T00-00-00-000Z_live.jsonl.lock.os"));
        write_session(
            &dir_a,
            "2026-01-04T00-00-00-000Z_gone.jsonl",
            Some("Gone"),
            "gone",
            &gone,
            2,
        );

        let all = list_all(&root, 10);
        assert_eq!(
            all.iter()
                .map(|s| s.entry.session_id.as_str())
                .collect::<Vec<_>>(),
            vec!["new", "old"]
        );
        assert_eq!(all[0].cwd, b.display().to_string());
        assert_eq!(all[1].cwd, a.display().to_string());
    }

    #[test]
    fn list_all_limit_counts_only_eligible_sessions() {
        let t = tempfile::tempdir().unwrap();
        let a = t.path().join("a");
        std::fs::create_dir_all(&a).unwrap();
        let gone = t.path().join("gone");
        let dir = t.path().join("sessions").join("d");
        // The two newest are unusable; the limit must reach past them.
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_x1.jsonl",
            None,
            "x1",
            &gone,
            1,
        );
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_x2.jsonl",
            None,
            "x2",
            &gone,
            2,
        );
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_ok1.jsonl",
            None,
            "ok1",
            &a,
            3,
        );
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_ok2.jsonl",
            None,
            "ok2",
            &a,
            4,
        );
        let all = list_all(&t.path().join("sessions"), 1);
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].entry.session_id, "ok1");
    }

    #[test]
    fn find_past_returns_the_eligible_session_with_its_cwd_or_nothing() {
        let t = tempfile::tempdir().unwrap();
        let a = t.path().join("a");
        std::fs::create_dir_all(&a).unwrap();
        let root = t.path().join("sessions");
        let dir = root.join("d");
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_abc.jsonl",
            Some("T"),
            "abc",
            &a,
            1,
        );
        write_session(
            &dir,
            "2026-01-01T00-00-00-000Z_busy.jsonl",
            Some("B"),
            "busy",
            &a,
            1,
        );
        let _held = hold_lock(&dir.join(".2026-01-01T00-00-00-000Z_busy.jsonl.lock.os"));
        let found = find_past(&root, "abc").unwrap();
        assert_eq!(found.cwd, a.display().to_string());
        assert_eq!(found.entry.title, "T");
        assert!(find_past(&root, "busy").is_none());
        assert!(find_past(&root, "../abc").is_none());
    }
}
