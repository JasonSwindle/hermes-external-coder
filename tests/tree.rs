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

const BUILD_ARTIFACT_DIRS: &[&str] = &["node_modules", "dist", ".astro"];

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
            let name_str: &str = name.as_ref();
            if name_str == "target"
                || BUILD_ARTIFACT_DIRS.contains(&name_str)
                || (skip_vendor && name_str == "vendor")
            {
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

fn is_docs_allowed_manifest(relative: &str) -> bool {
    relative == "docs/package.json" || relative == "docs/pnpm-lock.yaml"
}

fn is_docs_allowed_source(relative: &str, name: &str) -> bool {
    if relative.starts_with("docs/scripts/") && name.ends_with(".py") {
        return true;
    }
    let under_docs_src = relative.starts_with("docs/src/");
    let directly_under_docs = relative
        .strip_prefix("docs/")
        .is_some_and(|rest| !rest.contains('/'));
    (under_docs_src || directly_under_docs)
        && [".ts", ".mjs", ".js"].iter().any(|suffix| name.ends_with(suffix))
}

fn path_violations(relative: &str, name: &str, shipped: &BTreeSet<String>) -> Vec<String> {
    let mut violations = Vec::new();

    if is_manifest(name) {
        // A second-language manifest is never product code; a harness manifest belongs in
        // `scripts/`, not at the root. Under `docs/`, only the site manifest is allowed.
        let manifest_allowed =
            relative.split('/').next() == Some("scripts") || is_docs_allowed_manifest(relative);
        if !manifest_allowed {
            violations.push(format!("manifest: `{}`", relative));
        }
    }

    if is_foreign_source(name)
        && !is_reference_dir(relative)
        && !is_docs_allowed_source(relative, name)
    {
        if is_under_vendor(relative) {
            if shipped.contains(name) {
                violations.push(format!("vendored copy of our own source: `{}`", relative));
            }
        } else {
            violations.push(format!("foreign source: `{}`", relative));
        }
    }

    violations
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

        violations.extend(path_violations(&relative, &name, &shipped));
    }

    violations.sort();
    assert!(
        violations.is_empty(),
        "one binary, one language violated:\n{}",
        violations.join("\n")
    );
}

#[test]
fn docs_tooling_exception_does_not_widen() {
    let shipped = BTreeSet::new();

    assert!(path_violations("docs/scripts/docs-check.py", "docs-check.py", &shipped).is_empty());
    assert!(path_violations("docs/package.json", "package.json", &shipped).is_empty());
    assert!(
        path_violations("docs/src/content.config.ts", "content.config.ts", &shipped).is_empty()
    );
    assert!(
        path_violations("docs/astro.config.mjs", "astro.config.mjs", &shipped).is_empty()
    );

    assert_eq!(
        path_violations("docs/stray.py", "stray.py", &shipped),
        vec!["foreign source: `docs/stray.py`".to_string()]
    );
    assert_eq!(
        path_violations("stray.py", "stray.py", &shipped),
        vec!["foreign source: `stray.py`".to_string()]
    );
    assert_eq!(
        path_violations("docs/sub/package.json", "package.json", &shipped),
        vec!["manifest: `docs/sub/package.json`".to_string()]
    );
    assert_eq!(
        path_violations("docs/scripts/tool.ts", "tool.ts", &shipped),
        vec!["foreign source: `docs/scripts/tool.ts`".to_string()]
    );
    assert_eq!(
        path_violations("docs/sub/content.config.ts", "content.config.ts", &shipped),
        vec!["foreign source: `docs/sub/content.config.ts`".to_string()]
    );
}
