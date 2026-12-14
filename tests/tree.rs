use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

const ROOT_ALLOW: &[&str] = &[
    "Cargo.toml", "Cargo.lock", "src", "tests", "docker", "docs", "README.md", "target", ".git",
    ".gitignore", ".dockerignore", "vendor", "spec", "scripts", ".github",
];

// `spec/` holds the pi-run v5 reference implementation and `scripts/` the differential
// harness: the control kept beside the port, not product code. Foreign source is allowed
// only under these two top-level directories.
const REFERENCE_DIRS: &[&str] = &["spec", "scripts"];

fn is_reference_dir(relative: &str) -> bool {
    relative
        .split('/')
        .next()
        .is_some_and(|first| REFERENCE_DIRS.contains(&first))
}

const MANIFEST_NAMES: &[&str] = &[
    "pyproject.toml", "setup.py", "package.json", "go.mod", "pom.xml",
];

const FOREIGN_SUFFIXES: &[&str] = &[".py", ".ts", ".js", ".go"];

fn collect_files(dir: &Path, skip_vendor: bool, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else { return; };
    for entry in entries.flatten() {
        let name_os = entry.file_name();
        let name = name_os.to_string_lossy();
        if name.as_ref() == "." || name.as_ref() == ".." {
            continue;
        }
        let Ok(file_type) = entry.file_type() else { continue; };
        if file_type.is_dir() {
            if name.as_ref() == "target" || (skip_vendor && name.as_ref() == "vendor") {
                continue;
            }
            collect_files(&entry.path(), skip_vendor, out);
        } else {
            out.push(entry.path());
        }
    }
}

fn relative_path(root: &Path, path: &Path) -> String {
    let relative = path.strip_prefix(root).unwrap_or(path);
    relative
        .components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn is_manifest(name: &str) -> bool {
    MANIFEST_NAMES.contains(&name) || name.ends_with(".csproj")
}

fn is_foreign_source(name: &str) -> bool {
    FOREIGN_SUFFIXES.iter().any(|suffix| name.ends_with(*suffix))
}

fn is_under_vendor(relative: &str) -> bool {
    relative.split('/').any(|component| component == "vendor")
}

#[test]
fn repo_root_carries_one_language_only() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut violations = Vec::new();

    match fs::read_dir(root) {
        Ok(entries) => {
            for entry in entries.flatten() {
                let name_os = entry.file_name();
                let name = name_os.to_string_lossy().into_owned();
                if name == "." || name == ".." {
                    continue;
                }
                if !ROOT_ALLOW.contains(&name.as_str()) {
                    violations.push(format!("root: unexpected entry `{}`", name));
                }
            }
        }
        Err(error) => violations.push(format!("root: cannot read directory: {}", error)),
    }

    let mut shipped = BTreeSet::new();
    let mut files_outside_vendor = Vec::new();
    collect_files(root, true, &mut files_outside_vendor);
    for path in &files_outside_vendor {
        if let Some(name) = path.file_name() {
            shipped.insert(name.to_string_lossy().into_owned());
        }
    }

    let mut files = Vec::new();
    collect_files(root, false, &mut files);
    for path in &files {
        let name = match path.file_name() {
            Some(name) => name.to_string_lossy().into_owned(),
            None => continue,
        };
        let relative = relative_path(root, path);

        if is_manifest(&name) {
            // A second-language manifest is never product code; a harness manifest belongs in
            // `scripts/`, not at the root.
            let manifest_allowed = relative.split('/').next() == Some("scripts");
            if !manifest_allowed {
                violations.push(format!("manifest: `{}`", relative));
            }
        }

        if is_foreign_source(&name) && !is_reference_dir(&relative) {
            if is_under_vendor(&relative) {
                if shipped.contains(&name) {
                    violations.push(format!("vendored copy of our own source: `{}`", relative));
                }
            } else {
                violations.push(format!("foreign source: `{}`", relative));
            }
        }
    }

    violations.sort();
    assert!(
        violations.is_empty(),
        "one binary, one language violated:\n{}",
        violations.join("\n")
    );
}
