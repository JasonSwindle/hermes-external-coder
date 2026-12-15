#!/usr/bin/env python3
"""Check the external-coder documentation pages against the Rust source tree.

Usage:
    python3 docs/scripts/docs-check.py [--repo PATH]
    python3 scripts/docs-check.py [--repo PATH]
    python3 docs/scripts/docs-check.py [--repo PATH] --list-env

--repo defaults to the binary repository root, two levels up from docs/scripts/.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

PAGES = [
    "index.md",
    "install.md",
    "first-job.md",
    "configuration.md",
    "cli.md",
    "jobs-and-receipts.md",
    "troubleshooting.md",
]

BANNED = ["pi-runner", "spike", "pi/jobs", "pi/results"]

# Uppercase tokens that are useful in code spans/fences but are not env vars.
ALLOWED_UPPERCASE = {
    "DEBUG",
    "INFO",
    "WARNING",
    "ERROR",
    "CRITICAL",
    "ACCESS",
    "JSON",
    "MQTT",
    "DSH",
    "PI",
    "NDJSON",
    "JSONL",
    "HTTP",
    "HTTPS",
    "TLS",
    "QOS",
    "GET",
    "POST",
    "OK",
    "CLI",
    "API",
    "URL",
    "README",
    "MDX",
    "ASTRO",
    "STARLIGHT",
    "PNPM",
    "NODE",
    "GIT",
    "SQLITE",
    "UID",
    "GID",
    "PID",
    "YAML",
    "TOML",
    "UTF",
    "ASCII",
    "EPIPE",
    "EOF",
    "SIGINT",
    "SIGTERM",
    "SIGKILL",
    "SIGPIPE",
    "UUID",
    "USD",
    "BASH",
    "TMPFS",
    "STDOUT",
    "STDERR",
}

TOKEN_RE = re.compile(r"(?<![A-Za-z0-9_])[A-Z][A-Z0-9_]*[A-Z0-9](?![A-Za-z0-9_])")
PLAIN_ASSIGN_RE = re.compile(r"(?<![A-Za-z0-9_])([A-Z][A-Z0-9_]*[A-Z0-9])=")
ENV_LITERAL_RE = re.compile(r'"([A-Z][A-Z0-9_]*[A-Z0-9])"')
ENV_VALUE = r'"([A-Z][A-Z0-9_]*[A-Z0-9])"'

DIRECT_ENV_PATTERNS = [
    # std::env::var("X"), env::var("X"), env::var_os("X")
    re.compile(
        r'(?<![A-Za-z0-9_])(?:std::)?env::var(?:_os)?\s*\(\s*' + ENV_VALUE
    ),
    # env("X") (not a method .env(...))
    re.compile(r'(?<![A-Za-z0-9_.])env\s*\(\s*' + ENV_VALUE),
    # lookup("X"), env_nonempty("X"), env_default("X")
    re.compile(
        r'(?<![A-Za-z0-9_])(?:lookup|env_nonempty|env_default)\s*\(\s*'
        + ENV_VALUE
    ),
    # env_float(&env, "X", ...), env_int(...), env_flag(...)
    re.compile(
        r'(?<![A-Za-z0-9_])env_(?:float|int|flag)\s*\(\s*[^,\n]+,\s*'
        + ENV_VALUE
    ),
]


def find_function_body(text: str, name: str) -> str | None:
    """Return the body (between braces) of the first Rust fn `name`."""
    pattern = re.compile(r"\bfn\s+" + re.escape(name) + r"\b")
    match = pattern.search(text)
    if match is None:
        return None
    start = text.find("{", match.end())
    if start == -1:
        return None
    depth = 0
    index = start
    length = len(text)
    in_string = False
    in_char = False
    line_comment = False
    block_comment = False
    escape = False

    while index < length:
        char = text[index]
        nxt = text[index + 1] if index + 1 < length else ""
        if line_comment:
            if char == "\n":
                line_comment = False
            index += 1
            continue
        if block_comment:
            if char == "*" and nxt == "/":
                block_comment = False
                index += 2
                continue
            index += 1
            continue
        if in_string:
            if escape:
                escape = False
            elif char == "\\":
                escape = True
            elif char == '"':
                in_string = False
            index += 1
            continue
        if in_char:
            if escape:
                escape = False
            elif char == "\\":
                escape = True
            elif char == "'":
                in_char = False
            index += 1
            continue
        if char == "/" and nxt == "/":
            line_comment = True
            index += 2
            continue
        if char == "/" and nxt == "*":
            block_comment = True
            index += 2
            continue
        if char == '"':
            in_string = True
            index += 1
            continue
        if char == "'":
            in_char = True
            index += 1
            continue
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return text[start + 1 : index]
        index += 1
    return None


def extract_env_names(repo: Path) -> list[str] | None:
    """Derive the sorted env-name set from top-level src/*.rs.

    Returns None when there are no readable src/*.rs files.
    """
    src_dir = repo / "src"
    files = sorted(src_dir.glob("*.rs")) if src_dir.is_dir() else []
    readable: list[tuple[Path, str]] = []
    for path in files:
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        readable.append((path, text))
    if not readable:
        return None

    names: set[str] = set()
    for path, text in readable:
        for pattern in DIRECT_ENV_PATTERNS:
            for match in pattern.finditer(text):
                names.add(match.group(1))

        # Functions that read an env var through a variable name and hold an
        # array of the forwarded names (parent_env_snapshot in engine.rs).
        for match in re.finditer(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)\b", text):
            body = find_function_body(text, match.group(1))
            if body is None:
                continue
            if not re.search(
                r"(?:std::)?env::var(?:_os)?\s*\(\s*name\s*\)", body
            ):
                continue
            for array_match in re.finditer(r"\[([^\[\]]*)\]", body, re.S):
                for literal in ENV_LITERAL_RE.finditer(array_match.group(1)):
                    names.add(literal.group(1))

        # Accepted env-file keys in config.rs's canonical_env.
        if path.name == "config.rs":
            body = find_function_body(text, "canonical_env")
            if body is not None:
                for literal in ENV_LITERAL_RE.finditer(body):
                    names.add(literal.group(1))

    return sorted(names)


def extract_inline_spans(line: str) -> tuple[list[str], list[tuple[int, int]]]:
    """Return inline code-span contents and their character ranges."""
    spans: list[str] = []
    ranges: list[tuple[int, int]] = []
    index = 0
    length = len(line)
    while index < length:
        if line[index] != "`":
            index += 1
            continue
        run_end = index
        while run_end < length and line[run_end] == "`":
            run_end += 1
        run_length = run_end - index
        search = run_end
        close = -1
        while search < length:
            if line[search] == "`":
                candidate_end = search
                while candidate_end < length and line[candidate_end] == "`":
                    candidate_end += 1
                if candidate_end - search == run_length:
                    close = search
                    break
                search = candidate_end
            else:
                search += 1
        if close == -1:
            index = run_end
            continue
        spans.append(line[run_end:close])
        ranges.append((index, close + run_length))
        index = close + run_length
    return spans, ranges


def candidate_mentions(page_text: str) -> list[tuple[int, str]]:
    """Return (line_number, token) env-like mentions in a page."""
    mentions: list[tuple[int, str]] = []
    in_fence = False
    fence_char = ""
    fence_length = 0
    for line_number, line in enumerate(page_text.splitlines(), 1):
        stripped = line.lstrip()
        fence = re.match(r"(`{3,}|~{3,})", stripped)
        if not in_fence:
            if fence is not None:
                in_fence = True
                fence_char = fence.group(1)[0]
                fence_length = len(fence.group(1))
                continue
            spans, ranges = extract_inline_spans(line)
            for span in spans:
                for match in TOKEN_RE.finditer(span):
                    mentions.append((line_number, match.group(0)))
            # Plain text tokens immediately followed by '=' outside code spans.
            plain = list(line)
            for start, end in ranges:
                for position in range(start, min(end, len(plain))):
                    plain[position] = " "
            plain_text = "".join(plain)
            for match in PLAIN_ASSIGN_RE.finditer(plain_text):
                mentions.append((line_number, match.group(1)))
        else:
            if (
                fence is not None
                and fence.group(1)[0] == fence_char
                and len(fence.group(1)) >= fence_length
                and stripped[len(fence.group(1)) :].strip() == ""
            ):
                in_fence = False
                fence_char = ""
                fence_length = 0
                continue
            for match in TOKEN_RE.finditer(line):
                mentions.append((line_number, match.group(0)))
    return mentions


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Check external-coder docs against src/*.rs"
    )
    parser.add_argument(
        "--repo",
        default=None,
        help=(
            "path to the binary repo checkout "
            "(default: repository root, two levels up from docs/scripts)"
        ),
    )
    parser.add_argument(
        "--list-env",
        action="store_true",
        help="print the sorted env-name set derived from the source and exit",
    )
    args = parser.parse_args(argv)

    script_dir = Path(__file__).resolve().parent
    repo = (
        Path(args.repo)
        if args.repo is not None
        else script_dir.parent.parent
    )
    env_names = extract_env_names(repo)

    if args.list_env:
        if env_names is None:
            print(f"docs-check: no readable src/*.rs under {repo}", file=sys.stderr)
            return 1
        for name in env_names:
            print(name)
        return 0

    findings: list[str] = []
    env_set = set(env_names or [])
    if env_names is None:
        findings.append(f"source: no readable src/*.rs under {repo}")

    content_dir = script_dir.parent / "src" / "content" / "docs"

    page_texts: dict[str, str] = {}
    if not content_dir.is_dir():
        findings.append(f"content: missing content directory {content_dir}")
    else:
        actual_files = sorted(
            path.relative_to(content_dir).as_posix()
            for path in content_dir.rglob("*")
            if path.is_file()
        )
        for page in PAGES:
            page_path = content_dir / page
            if not page_path.is_file():
                findings.append(f"content: missing page {page}")
                continue
            try:
                page_texts[page] = page_path.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError):
                findings.append(f"{page}: unreadable page")
        for relative in actual_files:
            if relative not in PAGES:
                findings.append(f"content: unexpected page file {relative}")

    for page, text in page_texts.items():
        # (a) Every env name mentioned must be read by the binary source.
        if env_names is not None:
            for line_number, token in candidate_mentions(text):
                if token in ALLOWED_UPPERCASE or token in env_set:
                    continue
                findings.append(
                    f"{page}: {line_number}: env name {token} is not read in source"
                )

        # (c) Banned strings, case-insensitive plain substrings.
        for line_number, line in enumerate(text.splitlines(), 1):
            lowered = line.lower()
            for banned in BANNED:
                start = 0
                while True:
                    position = lowered.find(banned, start)
                    if position == -1:
                        break
                    findings.append(
                        f"{page}: {line_number}: banned string {banned}"
                    )
                    start = position + len(banned)

    # (b) configuration.md must name every env var read in source.
    configuration = page_texts.get("configuration.md")
    if configuration is not None and env_names is not None:
        for name in env_names:
            pattern = (
                r"(?<![A-Za-z0-9_])" + re.escape(name) + r"(?![A-Za-z0-9_])"
            )
            if re.search(pattern, configuration) is None:
                findings.append(f"configuration.md: missing env name {name}")

    findings.sort()
    if findings:
        for finding in findings:
            print(finding)
        print(f"docs-check: {len(findings)} finding(s)")
        return 1

    print(
        f"docs-check: OK ({len(PAGES)} pages, {len(env_names or [])} env vars read from source)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
