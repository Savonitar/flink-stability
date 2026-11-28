#!/usr/bin/env python3
"""Check local Markdown links and this project's historical evidence links.

No network requests are made. Ignored/untracked files (including local jobs/)
cannot satisfy a link. Fragments are checked against Markdown heading anchors;
non-Markdown fragments are left to their format's viewer.
Historical links are checked against the tracked publication manifest, including
the commit, archive members and release asset. This works in shallow clones.
"""
from __future__ import annotations

import argparse
import html
import json
import posixpath
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import SplitResult, unquote, urlsplit

MANIFEST = "docs/evidence/checkpoint-storage-publication-manifest.json"
REPOSITORY = "/Savonitar/flink-stability"


@dataclass(frozen=True)
class Link:
    line: int
    target: str


def prose(text: str, *, blank_inline_code: bool = True) -> str:
    """Blank code/comments while preserving line numbers and string offsets."""
    text = re.sub(r"<!--[\s\S]*?-->", lambda m: re.sub(r"[^\n]", " ", m[0]), text)
    lines = text.splitlines(keepends=True)
    fence = None
    for index, line in enumerate(lines):
        found = re.match(r" {0,3}(`{3,}|~{3,})", line)
        if fence is None and found:
            fence = found[1]
            lines[index] = re.sub(r"[^\n]", " ", line)
        elif fence is not None:
            lines[index] = re.sub(r"[^\n]", " ", line)
            if found and found[1][0] == fence[0] and len(found[1]) >= len(fence):
                fence = None
        elif blank_inline_code:
            # Markdown code spans require matching delimiter lengths.
            lines[index] = re.sub(r"(`+)(.*?)\1(?!`)", lambda m: " " * len(m[0]), line)
    return "".join(lines)


def _destination(value: str) -> str:
    value = value.strip()
    if value.startswith("<"):
        return value[1:value.index(">")]
    # An optional quoted title follows whitespace, outside the destination.
    value = re.split(r"\s+[\"']", value, maxsplit=1)[0].strip()
    return re.sub(r"\\([\\() ])", r"\1", value)


def links(text: str) -> list[Link]:
    text = prose(text)
    found: list[Link] = []
    definitions: dict[str, str] = {}
    definition_ranges = []
    for match in re.finditer(r"(?m)^ {0,3}\[([^\]]+)\]:\s*(<[^>]+>|\S+)(?:[^\n]*)", text):
        definitions[" ".join(match[1].casefold().split())] = _destination(match[2])
        definition_ranges.append(match.span())
        found.append(Link(text.count("\n", 0, match.start()) + 1, _destination(match[2])))
    # Balanced parentheses allow ordinary source filenames such as a(b).md.
    index = 0
    while index < len(text):
        start = text.find("](", index)
        if start < 0:
            break
        cursor, depth, angle = start + 2, 1, False
        while cursor < len(text) and depth:
            char = text[cursor]
            if char == "\\":
                cursor += 2
                continue
            if char == "<":
                angle = True
            elif char == ">":
                angle = False
            elif not angle and char == "(":
                depth += 1
            elif not angle and char == ")":
                depth -= 1
            cursor += 1
        if depth == 0:
            try:
                target = _destination(text[start + 2:cursor - 1])
            except ValueError:
                target = "<malformed-link>"
            found.append(Link(text.count("\n", 0, start) + 1, target))
        index = max(cursor, start + 2)
    for match in re.finditer(r"\[([^\]\n]+)\]\[([^\]\n]*)\]", text):
        if any(start <= match.start() < end for start, end in definition_ranges):
            continue
        label = " ".join((match[2] or match[1]).casefold().split())
        found.append(Link(text.count("\n", 0, match.start()) + 1,
                          definitions.get(label, "<undefined-reference:" + label + ">")))
    for match in re.finditer(r"\b(?:href|src)\s*=\s*([\"'])(.*?)\1", text, re.IGNORECASE):
        found.append(Link(text.count("\n", 0, match.start()) + 1, html.unescape(match[2])))
    return found


def anchors(text: str) -> set[str]:
    # Keep inline code text when deriving GitHub-style heading slugs.
    result: set[str] = set()
    counts: dict[str, int] = {}
    filtered = re.sub(r"`+", "", prose(text, blank_inline_code=False))
    headings = []
    lines = filtered.splitlines()
    for index, line in enumerate(lines):
        match = re.match(r" {0,3}#{1,6}\s+(.*?)\s*#*\s*$", line)
        if match:
            headings.append(match[1])
        elif index + 1 < len(lines) and line.strip() and re.fullmatch(r" {0,3}(=+|-+)\s*", lines[index + 1]):
            headings.append(line.strip())
    for heading in headings:
        heading = html.unescape(re.sub(r"<[^>]*>", "", heading)).lower()
        slug = "".join(c for c in heading if c.isalnum() or c in "_ -").replace(" ", "-")
        count = counts.get(slug, 0)
        counts[slug] = count + 1
        result.add(slug + (f"-{count}" if count else ""))
    result.update(re.findall(r"\b(?:id|name)=[\"']([^\"']+)[\"']", text))
    return result


def tracked_files(root: Path) -> set[str]:
    output = subprocess.check_output(
        ["git", "-c", "core.fsmonitor=false", "ls-files", "--cached", "-z"], cwd=root)
    return set(output.decode("utf-8").rstrip("\0").split("\0")) - {""}


def archive_target(url: SplitResult, published: str | None) -> tuple[str, str, str] | None:
    path = unquote(url.path)
    if url.hostname == "api.github.com" and path.casefold().startswith(
            f"/repos{REPOSITORY}/releases/assets/".casefold()):
        return "asset", "", ""
    if url.hostname != "github.com" or not path.casefold().startswith(REPOSITORY.casefold() + "/"):
        return None
    parts = path[len(REPOSITORY) + 1:].split("/", 2)
    if len(parts) == 3:
        kind, revision, target = parts
        if kind in {"blob", "tree"} and (revision == published or target.rstrip("/") == "docs/evidence"
                                         or target.startswith("docs/evidence/")):
            return kind, revision, target
        if (kind, revision) == ("releases", "download") and "checkpoint-storage-review-" in target:
            return "download", "", target
    return None


@dataclass(frozen=True)
class EvidenceArchive:
    commit: str
    members: set[str]
    asset_url: str
    download_path: str

    @classmethod
    def read(cls, root: Path, tracked: set[str]) -> EvidenceArchive:
        path = root / MANIFEST
        if MANIFEST not in tracked or any(p.is_symlink() for p in [path, *path.parents]):
            raise ValueError("expected a tracked, regular publication manifest")
        manifest = json.loads(path.read_text(encoding="utf-8"))
        archive = manifest["archive"]
        commit = archive["historicalPublicationCommit"]
        if not re.fullmatch("[0-9a-f]{40}", commit) or archive["releaseTagCommit"] != commit:
            raise ValueError("archive publication commit differs from the recorded release commit")
        if not re.fullmatch(r"https://api\.github\.com/repos/Savonitar/flink-stability/releases/assets/[0-9]+",
                            archive["assetApiUrl"]):
            raise ValueError("expected a numeric GitHub release asset URL")
        members = [*archive["earlierIndexMembers"], *archive["archiveOnlyMembers"],
                   *(entry["archiveMember"] for entry in manifest["entries"])]
        if len(members) != len(set(members)) or len(members) != archive["inventory"]["sourceFiles"]:
            raise ValueError("archive member inventory differs from the recorded file count")
        download_path = archive["releaseTag"] + "/" + archive["asset"]
        if archive["url"] != f"https://github.com{REPOSITORY}/releases/download/{download_path}":
            raise ValueError("release download URL differs from its recorded tag and asset name")
        return cls(commit, set(members), archive["assetApiUrl"], download_path)

    def check(self, url: SplitResult, kind: str, revision: str, target: str) -> None:
        if url.scheme != "https" or url.netloc != url.hostname:
            raise ValueError("expected a direct HTTPS archive link")
        if kind == "asset":
            if url.geturl() != self.asset_url:
                raise ValueError("release asset URL differs from the publication manifest")
        elif kind == "download":
            if target != self.download_path:
                raise ValueError("release download differs from the publication manifest")
        elif revision != self.commit:
            raise ValueError("archive link must use the full published commit")
        elif kind == "blob" and target not in self.members:
            raise ValueError("file is absent from the archive inventory")
        elif kind == "tree" and not any(name.startswith(target.rstrip("/") + "/") for name in self.members):
            raise ValueError("directory is absent from the archive inventory")


def check(root: Path, tracked: set[str] | None = None) -> tuple[int, list[str]]:
    root = root.resolve()
    tracked = tracked_files(root) if tracked is None else tracked
    errors: list[str] = []
    checked = 0
    anchor_cache: dict[str, set[str]] = {}
    archive = None
    if MANIFEST in tracked:
        try:
            archive = EvidenceArchive.read(root, tracked)
        except (OSError, ValueError, KeyError, TypeError) as error:
            errors.append(f"{MANIFEST}: {error}")
    for name in sorted(p for p in tracked if p.startswith("docs/") and p.endswith(".md")):
        source = root / name
        if any(parent.is_symlink() for parent in [source, *source.parents] if parent != root.parent):
            errors.append(f"{name}: source uses a symbolic link")
            continue
        if not source.is_file():
            errors.append(f"{name}: tracked source is missing")
            continue
        for link in links(source.read_text(encoding="utf-8")):
            url = urlsplit(link.target)
            prefix = f"{name}:{link.line}: {link.target}: "
            historical = archive_target(url, archive.commit if archive else None)
            if historical is not None:
                checked += 1
                try:
                    if archive is None:
                        raise ValueError("missing or invalid tracked publication manifest")
                    archive.check(url, *historical)
                except (OSError, ValueError, KeyError, TypeError) as error:
                    errors.append(prefix + str(error))
                continue
            if url.scheme in {"http", "https", "mailto", "data"} or link.target.startswith("//"):
                continue
            checked += 1
            decoded = unquote(url.path)
            if url.scheme or decoded.startswith("/") or "\\" in decoded or "\0" in decoded:
                errors.append(prefix + "absolute or unsupported local target")
                continue
            target = posixpath.normpath(posixpath.join(posixpath.dirname(name), decoded)) if decoded else name
            if target == ".." or target.startswith("../"):
                errors.append(prefix + "target escapes repository")
                continue
            # Repository directories are valid only when they contain tracked files.
            directory = any(p.startswith(target.rstrip("/") + "/") for p in tracked)
            if target not in tracked and not directory:
                errors.append(prefix + "target is not tracked")
                continue
            path = root / target
            if any(parent.is_symlink() for parent in [path, *path.parents] if parent != root.parent):
                errors.append(prefix + "symbolic-link target is unsupported")
                continue
            if not path.exists():
                errors.append(prefix + "tracked target is missing")
                continue
            if url.fragment and target.endswith(".md"):
                if target not in anchor_cache:
                    anchor_cache[target] = anchors(path.read_text(encoding="utf-8"))
                if unquote(url.fragment) not in anchor_cache[target]:
                    errors.append(prefix + "Markdown heading anchor is absent")
    return checked, errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args()
    count, errors = check(args.root)
    for error in errors:
        print(error)
    print(f"Checked {count} local and archive documentation links; {len(errors)} error(s).")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
