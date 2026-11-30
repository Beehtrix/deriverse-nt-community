//! Every wait of a session's task polls the session's end first (spec
//! Invariant 18): each `tokio::select!` in the crate is `biased;` and its
//! first arm is the cancellation. Polled in random order, a task that had
//! another event ready when the session ended acted on it.

use std::path::{Path, PathBuf};

fn rust_files(dir: &Path, into: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("readable dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            rust_files(&path, into);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            into.push(path);
        }
    }
}

#[test]
fn every_select_polls_the_session_end_first() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    rust_files(&root.join("src"), &mut files);
    rust_files(&root.join("bin"), &mut files);
    let (mut selects, mut unordered) = (0, Vec::new());
    for file in files {
        let source = std::fs::read_to_string(&file).expect("readable source");
        let lines: Vec<&str> = source.lines().map(str::trim).collect();
        for (at, _) in lines
            .iter()
            .enumerate()
            .filter(|(_, line)| line.ends_with("tokio::select! {"))
        {
            selects += 1;
            let mut code = lines[at + 1..]
                .iter()
                .filter(|line| !line.is_empty() && !line.starts_with("//"));
            let biased = code.next() == Some(&"biased;");
            let cancel_first = code
                .next()
                .is_some_and(|arm| arm.starts_with("() = cancel.cancelled() =>"));
            if !(biased && cancel_first) {
                let file = file.strip_prefix(root).expect("under the crate");
                unordered.push(format!("{}:{}", file.display(), at + 1));
            }
        }
    }
    assert!(
        selects >= 8,
        "the scan found {selects} selects: it is blind"
    );
    assert!(
        unordered.is_empty(),
        "selects that do not poll the session's end first: {unordered:?}"
    );
}
