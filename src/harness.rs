//! Harness modules loaded from TOML manifests.
//!
//! Built-in `pi` stays implemented in code in the `run` driver. Other harnesses
//! are described by `*.toml` files under `HARNESS_DIR` (default
//! `/etc/external-coder/harnesses`). This module parses and validates those
//! manifests, resolves their argv placeholders, and implements
//! `external-coder harness list [--json]`.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use serde::Serialize;

pub const DEFAULT_HARNESS_DIR: &str = "/etc/external-coder/harnesses";
pub const SUPPORTED_SCHEMA_MAJOR: i64 = 1;
pub const SUPPORTED_STREAMS: [&str; 3] = ["pi-jsonl", "dsh-ndjson", "raw"];

const DEFAULT_MODEL_FALLBACK: &str = "opencode-go/deepseek-v4.1-flash";
const KNOWN_KEYS: [&str; 7] = [
    "schema",
    "name",
    "command",
    "argv",
    "stdin",
    "stream",
    "capabilities",
];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StreamKind {
    PiJsonl,
    DshNdjson,
    Raw,
}

impl StreamKind {
    pub fn as_str(self) -> &'static str {
        match self {
            StreamKind::PiJsonl => "pi-jsonl",
            StreamKind::DshNdjson => "dsh-ndjson",
            StreamKind::Raw => "raw",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw {
            "pi-jsonl" => Ok(StreamKind::PiJsonl),
            "dsh-ndjson" => Ok(StreamKind::DshNdjson),
            "raw" => Ok(StreamKind::Raw),
            _ => Err(format!(
                "unknown stream \"{raw}\" (supported: {})",
                SUPPORTED_STREAMS.join(", ")
            )),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StdinMode {
    Task,
    None,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum CapabilityValue {
    String(String),
    Bool(bool),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub name: String,
    pub command: String,
    pub argv: Vec<String>,
    pub stdin: StdinMode,
    pub stream: StreamKind,
    pub capabilities: BTreeMap<String, CapabilityValue>,
    pub file_name: String,
}

pub struct LoadOutcome {
    pub manifests: Vec<Manifest>,
    pub errors: Vec<String>,
}

struct RawDoc {
    filename: String,
    stem: String,
    table: toml::Table,
    name_candidate: Option<String>,
}

pub fn harness_dir() -> PathBuf {
    match std::env::var("HARNESS_DIR") {
        Ok(value) if !value.is_empty() => PathBuf::from(value),
        _ => PathBuf::from(DEFAULT_HARNESS_DIR),
    }
}

pub fn load_env() -> LoadOutcome {
    load_dir(&harness_dir())
}

pub fn load_dir(dir: &Path) -> LoadOutcome {
    let mut errors = Vec::new();
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => {
            return LoadOutcome {
                manifests: Vec::new(),
                errors: Vec::new(),
            }
        }
    };

    let mut files: Vec<(String, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|extension| extension.to_str()) != Some("toml") {
            continue;
        }
        let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        match fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => {
                files.push((file_name.to_string(), path));
            }
            _ => continue,
        }
    }
    files.sort_by(|left, right| left.0.cmp(&right.0));

    let mut docs: Vec<RawDoc> = Vec::new();
    for (filename, path) in files {
        let stem = filename
            .strip_suffix(".toml")
            .unwrap_or(&filename)
            .to_string();
        let text = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) => {
                errors.push(format!(
                    "harness \"{stem}\" ({filename}): could not read manifest: {error}"
                ));
                continue;
            }
        };
        let value: toml::Value = match toml::from_str(&text) {
            Ok(value) => value,
            Err(error) => {
                errors.push(format!(
                    "harness \"{stem}\" ({filename}): parse error: {error}"
                ));
                continue;
            }
        };
        let table = match value {
            toml::Value::Table(table) => table,
            _ => {
                errors.push(format!(
                    "harness \"{stem}\" ({filename}): parse error: manifest root must be a table"
                ));
                continue;
            }
        };
        let name_candidate = match table.get("name") {
            Some(toml::Value::String(name)) if !name.is_empty() => Some(name.clone()),
            _ => None,
        };
        docs.push(RawDoc {
            filename,
            stem,
            table,
            name_candidate,
        });
    }

    // Duplicate names and the reserved built-in name are checked across the
    // whole loaded set before per-file validation (including the stem check).
    let mut owners: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (index, doc) in docs.iter().enumerate() {
        if let Some(name) = &doc.name_candidate {
            owners.entry(name.clone()).or_default().push(index);
        }
    }
    let mut duplicate = vec![false; docs.len()];
    for (name, indices) in &owners {
        if name.as_str() == "pi" {
            for index in indices {
                duplicate[*index] = true;
                errors.push(format!(
                    "harness \"pi\" ({}): key \"name\": duplicate module name \"pi\" is reserved for the built-in module",
                    docs[*index].filename
                ));
            }
        }
        if indices.len() > 1 {
            let file_names = indices
                .iter()
                .map(|index| docs[*index].filename.clone())
                .collect::<Vec<_>>()
                .join(", ");
            for index in indices {
                duplicate[*index] = true;
                errors.push(format!(
                    "harness \"{name}\" ({}): key \"name\": duplicate module name \"{name}\" across files {file_names}",
                    docs[*index].filename
                ));
            }
        }
    }

    let mut manifests = Vec::new();
    for (index, doc) in docs.iter().enumerate() {
        if duplicate[index] {
            continue;
        }
        match validate_manifest(doc) {
            Ok(manifest) => manifests.push(manifest),
            Err(mut file_errors) => errors.append(&mut file_errors),
        }
    }

    LoadOutcome { manifests, errors }
}

fn validate_manifest(doc: &RawDoc) -> Result<Manifest, Vec<String>> {
    let table = &doc.table;
    let label = doc
        .name_candidate
        .clone()
        .unwrap_or_else(|| doc.stem.clone());
    let mut errors = Vec::new();

    for key in table.keys() {
        if !KNOWN_KEYS.contains(&key.as_str()) {
            errors.push(format!(
                "harness \"{label}\" ({}): unknown top-level key \"{key}\"",
                doc.filename
            ));
        }
    }
    for key in KNOWN_KEYS {
        if !table.contains_key(key) {
            if key == "schema" {
                errors.push(format!(
                    "harness \"{label}\" ({}): missing required key \"schema\" (supported major range: {SUPPORTED_SCHEMA_MAJOR})",
                    doc.filename
                ));
            } else {
                errors.push(format!(
                    "harness \"{label}\" ({}): missing required key \"{key}\"",
                    doc.filename
                ));
            }
        }
    }

    match table.get("schema") {
        Some(toml::Value::Integer(value)) => {
            if *value != SUPPORTED_SCHEMA_MAJOR {
                errors.push(format!(
                    "harness \"{label}\" ({}): schema = {value} is not supported (supported major range: {SUPPORTED_SCHEMA_MAJOR})",
                    doc.filename
                ));
            }
        }
        Some(_) => errors.push(format!(
            "harness \"{label}\" ({}): key \"schema\" must be an integer (supported major range: {SUPPORTED_SCHEMA_MAJOR})",
            doc.filename
        )),
        None => {}
    }

    let name = match table.get("name") {
        Some(toml::Value::String(value)) if !value.is_empty() => {
            if value != &doc.stem {
                errors.push(format!(
                    "harness \"{value}\" ({}): key \"name\" value \"{value}\" does not match file stem \"{}\"",
                    doc.filename, doc.stem
                ));
            }
            Some(value.clone())
        }
        Some(toml::Value::String(_)) => {
            errors.push(format!(
                "harness \"{label}\" ({}): key \"name\" must be a non-empty string",
                doc.filename
            ));
            None
        }
        Some(_) => {
            errors.push(format!(
                "harness \"{label}\" ({}): key \"name\" must be a non-empty string",
                doc.filename
            ));
            None
        }
        None => None,
    };

    let command = match table.get("command") {
        Some(toml::Value::String(value)) => {
            let mut valid = true;
            if value.is_empty() {
                errors.push(format!(
                    "harness \"{label}\" ({}): key \"command\" must be a non-empty executable name",
                    doc.filename
                ));
                valid = false;
            }
            if value.contains('/') || value.contains('\\') {
                errors.push(format!(
                    "harness \"{label}\" ({}): key \"command\" must not contain path separators",
                    doc.filename
                ));
                valid = false;
            }
            if value.chars().any(char::is_control) {
                errors.push(format!(
                    "harness \"{label}\" ({}): key \"command\" must not contain control characters",
                    doc.filename
                ));
                valid = false;
            }
            if valid {
                Some(value.clone())
            } else {
                None
            }
        }
        Some(_) => {
            errors.push(format!(
                "harness \"{label}\" ({}): key \"command\" must be a string",
                doc.filename
            ));
            None
        }
        None => None,
    };

    let stdin = match table.get("stdin") {
        Some(toml::Value::String(value)) if value == "task" => Some(StdinMode::Task),
        Some(toml::Value::String(value)) if value == "none" => Some(StdinMode::None),
        Some(toml::Value::String(value)) => {
            errors.push(format!(
                "harness \"{label}\" ({}): key \"stdin\" value \"{value}\" must be \"task\" or \"none\"",
                doc.filename
            ));
            None
        }
        Some(_) => {
            errors.push(format!(
                "harness \"{label}\" ({}): key \"stdin\" must be \"task\" or \"none\"",
                doc.filename
            ));
            None
        }
        None => None,
    };

    let stream = match table.get("stream") {
        Some(toml::Value::String(value)) => match StreamKind::parse(value) {
            Ok(kind) => Some(kind),
            Err(message) => {
                errors.push(format!(
                    "harness \"{label}\" ({}): key \"stream\": {message}",
                    doc.filename
                ));
                None
            }
        },
        Some(_) => {
            errors.push(format!(
                "harness \"{label}\" ({}): key \"stream\" must be a string (supported: {})",
                doc.filename,
                SUPPORTED_STREAMS.join(", ")
            ));
            None
        }
        None => None,
    };

    let mut capabilities = BTreeMap::new();
    match table.get("capabilities") {
        Some(toml::Value::Table(map)) => {
            for (key, value) in map.iter() {
                match value {
                    toml::Value::String(text) => {
                        capabilities
                            .insert(key.clone(), CapabilityValue::String(text.clone()));
                    }
                    toml::Value::Boolean(flag) => {
                        capabilities.insert(key.clone(), CapabilityValue::Bool(*flag));
                    }
                    _ => errors.push(format!(
                        "harness \"{label}\" ({}): key \"capabilities\" capability \"{key}\" must be a string or bool",
                        doc.filename
                    )),
                }
            }
        }
        Some(_) => errors.push(format!(
            "harness \"{label}\" ({}): key \"capabilities\" must be a table",
            doc.filename
        )),
        None => {}
    }

    let mut argv: Option<Vec<String>> = None;
    match table.get("argv") {
        Some(toml::Value::Array(items)) => {
            let mut args = Vec::new();
            let mut valid = true;
            for (index, item) in items.iter().enumerate() {
                match item {
                    toml::Value::String(text) => {
                        args.push(text.clone());
                        if text.chars().any(char::is_control) {
                            errors.push(format!(
                                "harness \"{label}\" ({}): key \"argv\" element {index} contains a control character",
                                doc.filename
                            ));
                            valid = false;
                        }
                        if let Some(message) = validate_placeholder(text, stdin, stream) {
                            errors.push(format!(
                                "harness \"{label}\" ({}): key \"argv\": {message}",
                                doc.filename
                            ));
                            valid = false;
                        }
                    }
                    _ => {
                        errors.push(format!(
                            "harness \"{label}\" ({}): key \"argv\" element {index} must be a string",
                            doc.filename
                        ));
                        valid = false;
                    }
                }
            }
            if valid {
                argv = Some(args);
            }
        }
        Some(_) => errors.push(format!(
            "harness \"{label}\" ({}): key \"argv\" must be an array of strings",
            doc.filename
        )),
        None => {}
    }

    if !errors.is_empty() {
        return Err(errors);
    }

    let (Some(name), Some(command), Some(argv), Some(stdin), Some(stream)) =
        (name, command, argv, stdin, stream)
    else {
        return Err(vec![format!(
            "harness \"{label}\" ({}): manifest is incomplete",
            doc.filename
        )]);
    };

    Ok(Manifest {
        name,
        command,
        argv,
        stdin,
        stream,
        capabilities,
        file_name: doc.filename.clone(),
    })
}

fn validate_placeholder(
    argument: &str,
    stdin: Option<StdinMode>,
    stream: Option<StreamKind>,
) -> Option<String> {
    let known = matches!(
        argument,
        "{perms}" | "{model}" | "{task}" | "{tools}" | "{project}"
    );
    if known {
        if argument == "{task}" {
            if let Some(mode) = stdin {
                if mode != StdinMode::None {
                    return Some(
                        "placeholder {task} conflicts with stdin (only allowed when stdin = \"none\")"
                            .to_string(),
                    );
                }
            }
        }
        if argument == "{tools}" {
            if let Some(kind) = stream {
                if kind != StreamKind::PiJsonl {
                    return Some(format!(
                        "placeholder {{tools}} conflicts with stream = \"{}\" (only allowed when stream = \"pi-jsonl\")",
                        kind.as_str()
                    ));
                }
            }
        }
        return None;
    }
    if !argument.contains('{') && !argument.contains('}') {
        return None;
    }
    if argument.starts_with('{') && argument.ends_with('}') {
        Some(format!("unknown placeholder \"{argument}\""))
    } else {
        Some(format!(
            "placeholder must be a whole argv element, got \"{argument}\""
        ))
    }
}

pub fn resolve_argv(
    manifest: &Manifest,
    task: &str,
    project: &Path,
    model: &str,
    perms: &str,
    tools: &str,
) -> Result<Vec<String>, String> {
    let project_path = if project.is_absolute() {
        project.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(project)
    };
    let project_text = project_path.to_string_lossy().into_owned();
    let model_value = if model.is_empty() {
        DEFAULT_MODEL_FALLBACK
    } else {
        model
    };
    let perms_trimmed = perms.trim();
    let perms_value = if perms_trimmed.is_empty() {
        "workspace-write"
    } else {
        perms_trimmed
    };

    let mut resolved = Vec::with_capacity(manifest.argv.len());
    for argument in &manifest.argv {
        let value = match argument.as_str() {
            "{perms}" => perms_value.to_string(),
            "{model}" => model_value.to_string(),
            "{task}" => task.to_string(),
            "{tools}" => tools.to_string(),
            "{project}" => project_text.clone(),
            other if other.contains('{') || other.contains('}') => {
                return Err(format!(
                    "harness \"{}\": key \"argv\": unsupported placeholder in \"{other}\"",
                    manifest.name
                ));
            }
            other => other.to_string(),
        };
        if value.chars().any(char::is_control) {
            return Err(format!(
                "harness \"{}\": key \"argv\": resolved argument contains a control character",
                manifest.name
            ));
        }
        resolved.push(value);
    }
    Ok(resolved)
}

pub fn resolve_command_on_path(command: &str, path_env: &str) -> Option<PathBuf> {
    for entry in path_env.split(':') {
        let directory = if entry.is_empty() {
            PathBuf::from(".")
        } else {
            PathBuf::from(entry)
        };
        let candidate = directory.join(command);
        let Ok(metadata) = fs::metadata(&candidate) else {
            continue;
        };
        if metadata.is_file() && metadata.permissions().mode() & 0o111 != 0 {
            return Some(candidate);
        }
    }
    None
}

pub fn harness_names(outcome: &LoadOutcome) -> Vec<String> {
    let mut names: Vec<String> = outcome
        .manifests
        .iter()
        .map(|manifest| manifest.name.clone())
        .collect();
    names.sort();
    names
}

#[derive(Serialize)]
struct ListEntry {
    name: String,
    stream: &'static str,
    capabilities: BTreeMap<String, CapabilityValue>,
    command: String,
}

fn format_capabilities(capabilities: &BTreeMap<String, CapabilityValue>) -> String {
    if capabilities.is_empty() {
        return "-".to_string();
    }
    capabilities
        .iter()
        .map(|(key, value)| {
            let rendered = match value {
                CapabilityValue::String(text) => text.clone(),
                CapabilityValue::Bool(flag) => flag.to_string(),
            };
            format!("{key}={rendered}")
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn list_command(outcome: &LoadOutcome, json: bool) -> i32 {
    for error in &outcome.errors {
        eprintln!("{error}");
    }
    let path_env = std::env::var("PATH").unwrap_or_default();
    let mut entries = Vec::new();
    for manifest in &outcome.manifests {
        let command = resolve_command_on_path(&manifest.command, &path_env)
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_else(|| manifest.command.clone());
        if json {
            entries.push(ListEntry {
                name: manifest.name.clone(),
                stream: manifest.stream.as_str(),
                capabilities: manifest.capabilities.clone(),
                command,
            });
        } else {
            println!(
                "{}\tstream={}\tcommand={}\tcapabilities={}",
                manifest.name,
                manifest.stream.as_str(),
                command,
                format_capabilities(&manifest.capabilities)
            );
        }
    }
    if json {
        match serde_json::to_string_pretty(&entries) {
            Ok(text) => println!("{text}"),
            Err(error) => {
                eprintln!("harness list: could not render JSON: {error}");
                return 1;
            }
        }
    }
    if outcome.errors.is_empty() {
        0
    } else {
        1
    }
}

pub fn main(argv: &[String]) -> i32 {
    const USAGE: &str = "usage: external-coder harness list [--json]";
    let Some(first) = argv.first() else {
        println!("{USAGE}");
        return 2;
    };
    match first.as_str() {
        "-h" | "--help" => {
            println!("{USAGE}");
            return 0;
        }
        "list" => {}
        _ => {
            eprintln!("{USAGE}");
            return 2;
        }
    }
    let rest = &argv[1..];
    let json = if rest.is_empty() {
        false
    } else if rest.len() == 1 {
        match rest[0].as_str() {
            "-h" | "--help" => {
                println!("{USAGE}");
                return 0;
            }
            "--json" => true,
            _ => {
                eprintln!("{USAGE}");
                return 2;
            }
        }
    } else {
        eprintln!("{USAGE}");
        return 2;
    };
    let outcome = load_env();
    list_command(&outcome, json)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0);
            let path = std::env::temp_dir().join(format!(
                "harness-rs-{}-{tag}-{nanos}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::SeqCst)
            ));
            fs::create_dir_all(&path).expect("create temp dir");
            Self(path)
        }

        fn write(&self, name: &str, contents: &str) {
            fs::write(self.0.join(name), contents).expect("write manifest");
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn parses_valid_manifest_and_carries_capabilities() {
        let dir = TempDir::new("valid");
        dir.write(
            "demo.toml",
            concat!(
                "schema = 1\n",
                "name = \"demo\"\n",
                "command = \"demo-bin\"\n",
                "argv = [\"--task\", \"{task}\"]\n",
                "stdin = \"none\"\n",
                "stream = \"raw\"\n",
                "capabilities = { flag = true, label = \"hello\" }\n"
            ),
        );
        let outcome = load_dir(&dir.0);
        assert!(
            outcome.errors.is_empty(),
            "unexpected errors: {:?}",
            outcome.errors
        );
        assert_eq!(outcome.manifests.len(), 1);
        let manifest = &outcome.manifests[0];
        assert_eq!(manifest.name, "demo");
        assert_eq!(manifest.command, "demo-bin");
        assert_eq!(
            manifest.argv,
            vec!["--task".to_string(), "{task}".to_string()]
        );
        assert_eq!(manifest.stdin, StdinMode::None);
        assert_eq!(manifest.stream, StreamKind::Raw);
        assert_eq!(manifest.file_name, "demo.toml");
        assert_eq!(
            manifest.capabilities.get("flag"),
            Some(&CapabilityValue::Bool(true))
        );
        assert_eq!(
            manifest.capabilities.get("label"),
            Some(&CapabilityValue::String("hello".to_string()))
        );
    }

    #[test]
    fn unknown_placeholder_names_module_and_argv() {
        let dir = TempDir::new("placeholder");
        dir.write(
            "ph.toml",
            concat!(
                "schema = 1\n",
                "name = \"ph\"\n",
                "command = \"ph-bin\"\n",
                "argv = [\"{bogus}\"]\n",
                "stdin = \"none\"\n",
                "stream = \"raw\"\n",
                "capabilities = {}\n"
            ),
        );
        let outcome = load_dir(&dir.0);
        assert!(outcome.manifests.is_empty());
        let errors = outcome.errors.join("\n");
        assert!(errors.contains("ph"), "{errors}");
        assert!(errors.contains("argv"), "{errors}");
    }

    #[test]
    fn task_placeholder_conflicts_with_task_stdin() {
        let dir = TempDir::new("task-stdin");
        dir.write(
            "ph.toml",
            concat!(
                "schema = 1\n",
                "name = \"ph\"\n",
                "command = \"ph-bin\"\n",
                "argv = [\"{task}\"]\n",
                "stdin = \"task\"\n",
                "stream = \"raw\"\n",
                "capabilities = {}\n"
            ),
        );
        let outcome = load_dir(&dir.0);
        assert!(outcome.manifests.is_empty());
        let errors = outcome.errors.join("\n");
        assert!(errors.contains("ph"), "{errors}");
        assert!(errors.contains("argv"), "{errors}");
        assert!(errors.contains("stdin"), "{errors}");
    }

    #[test]
    fn tools_placeholder_requires_pi_jsonl_stream() {
        let dir = TempDir::new("tools-stream");
        dir.write(
            "ph.toml",
            concat!(
                "schema = 1\n",
                "name = \"ph\"\n",
                "command = \"ph-bin\"\n",
                "argv = [\"{tools}\"]\n",
                "stdin = \"none\"\n",
                "stream = \"raw\"\n",
                "capabilities = {}\n"
            ),
        );
        let outcome = load_dir(&dir.0);
        assert!(outcome.manifests.is_empty());
        let errors = outcome.errors.join("\n");
        assert!(errors.contains("ph"), "{errors}");
        assert!(errors.contains("argv"), "{errors}");
    }

    #[test]
    fn control_character_in_argv_is_refused() {
        let dir = TempDir::new("control");
        dir.write(
            "ph.toml",
            concat!(
                "schema = 1\n",
                "name = \"ph\"\n",
                "command = \"ph-bin\"\n",
                "argv = [\"bad\\narg\"]\n",
                "stdin = \"none\"\n",
                "stream = \"raw\"\n",
                "capabilities = {}\n"
            ),
        );
        let outcome = load_dir(&dir.0);
        assert!(outcome.manifests.is_empty());
        let errors = outcome.errors.join("\n");
        assert!(errors.contains("ph"), "{errors}");
        assert!(errors.contains("argv"), "{errors}");
    }

    #[test]
    fn embedded_placeholder_is_refused() {
        let dir = TempDir::new("embedded");
        dir.write(
            "ph.toml",
            concat!(
                "schema = 1\n",
                "name = \"ph\"\n",
                "command = \"ph-bin\"\n",
                "argv = [\"--x={model}\"]\n",
                "stdin = \"none\"\n",
                "stream = \"raw\"\n",
                "capabilities = {}\n"
            ),
        );
        let outcome = load_dir(&dir.0);
        assert!(outcome.manifests.is_empty());
        let errors = outcome.errors.join("\n");
        assert!(errors.contains("ph"), "{errors}");
        assert!(errors.contains("argv"), "{errors}");
    }

    #[test]
    fn name_must_match_file_stem() {
        let dir = TempDir::new("stem");
        dir.write(
            "mismatch.toml",
            concat!(
                "schema = 1\n",
                "name = \"other\"\n",
                "command = \"x\"\n",
                "argv = []\n",
                "stdin = \"none\"\n",
                "stream = \"raw\"\n",
                "capabilities = {}\n"
            ),
        );
        let outcome = load_dir(&dir.0);
        assert!(outcome.manifests.is_empty());
        let errors = outcome.errors.join("\n");
        assert!(errors.contains("name"), "{errors}");
        assert!(errors.contains("mismatch"), "{errors}");
        assert!(errors.contains("other"), "{errors}");
    }
}
