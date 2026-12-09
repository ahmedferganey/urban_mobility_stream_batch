"""Assemble an assignment ZIP or independently validate a previously assembled ZIP."""

import argparse
import hashlib
import json
import os
import shutil
import tempfile
from pathlib import Path, PurePosixPath
from zipfile import ZIP_DEFLATED, ZipFile

from reconcile.inputs import identifier
from reporting.evidence import METRICS, TABLES, TOPICS, build, read

PROJECT = Path(__file__).resolve().parents[2]
DOCS = {"docs/deployment.md", "docs/versions.md", "docs/submission/contributions.md"}
SCREENS = {
    "docs/submission/screenshots/" + s + ".png" for s in ("hdfs", "spark", "flink")
}
SLIDES = {"docs/submission/presentation.pdf", "docs/submission/presentation.pptx"}


def runtime_files():
    names = {
        ".dockerignore",
        "compose.yaml",
        "pyproject.toml",
        "config/project.yaml",
        "docker/requirements.lock",
        "docker/entrypoints/hdfs.sh",
    }
    names.update(
        "docker/" + n + ".Dockerfile"
        for n in ("jobs", "flink", "kafka", "hadoop", "spark")
    )
    for script in (
        "start",
        "ingest",
        "batch",
        "batch-runner",
        "replay",
        "stream",
        "stream-client",
        "reconcile",
        "export-evidence",
        "package-submission",
    ):
        names.add("scripts/" + script + ".sh")
    # Keep the program inventory independent of the archive being inspected.
    for module in ("batch", "common", "replay", "stream", "reconcile", "reporting"):
        names.update(
            str(p.relative_to(PROJECT)) for p in (PROJECT / "src" / module).glob("*.py")
        )
    return names


def release(snapshot, report):
    if report["dataset"] != "assignment":
        raise ValueError("only assignment measurements can be packaged")
    if any(f["status"] == "NOT_RUN" for f in report["fields"].values()):
        raise ValueError("unresolved assignment fingerprint")
    batch = snapshot / report["batch_run_id"]
    run = snapshot / report["run_id"]
    stream = run / report["pass_id"]
    day = report["fields"]["comparison"]["value"]["local_date"]
    ingest = read(batch / "ingest.json")
    months = {f"2025{m:02d}-citibike-tripdata.zip" for m in range(1, 8)}
    if (
        any(
            not p["source"].startswith(p["archive"][4:6] + "/") for p in ingest["parts"]
        )
        or set(ingest["archives"]) != months
        or {p["archive"] for p in ingest["parts"]} != months
        or not 0 < ingest["bytes"] <= 5_000_000_000
    ):
        raise ValueError("incomplete seven-month assignment load")
    required = [batch / (t + ".csv") for t in TABLES] + [
        stream / (t + ".jsonl") for t in TOPICS
    ]
    required += [
        stream / ("reconcile-" + day) / name
        for name in (
            "stations.csv",
            "summary.json",
            "discrepancies.json",
            "busiest-ten.csv",
        )
    ]
    for path in required:
        if not path.is_file():
            raise ValueError("missing assignment artifact " + path.name)


def file_hash(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def packaged_revision(inventory):
    # Identify the actual runnable files, including working-tree edits.
    hashes = {name: inventory[name] for name in sorted(runtime_files())}
    return (
        "package-"
        + hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()
    )


def validate_zip(path):
    with ZipFile(path) as z, tempfile.TemporaryDirectory() as tmp:
        members = z.namelist()
        names = set(members)
        required = (
            runtime_files()
            | DOCS
            | SCREENS
            | {
                "REVISION",
                "inventory.json",
                "results/fingerprint.json",
                "results/fingerprint.md",
            }
        )
        if len(names) != len(members) or required - names or len(names & SLIDES) != 1:
            raise ValueError(
                "missing or duplicated ZIP components: " + str(sorted(required - names))
            )
        inventory = json.loads(z.read("inventory.json"))
        if set(inventory) != names - {"inventory.json"}:
            raise ValueError("ZIP inventory mismatch")
        base = Path(tmp)
        for name in sorted(inventory):
            parts = PurePosixPath(name)
            if (
                parts.is_absolute()
                or ".." in parts.parts
                or str(parts) != name
                or "\\" in name
                or (name not in required | SLIDES and not name.startswith("results/"))
            ):
                raise ValueError("unexpected archive member: " + name)
            dest = base / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            with z.open(name) as src, dest.open("wb") as f:
                shutil.copyfileobj(src, f)
            if file_hash(dest) != inventory[name]:
                raise ValueError("artifact checksum mismatch")
            if dest.stat().st_size == 0 and not (
                name.endswith("/__init__.py") or name.endswith(".jsonl")
            ):
                raise ValueError("empty archive component: " + name)
        if (base / "REVISION").read_text().strip() != packaged_revision(inventory):
            raise ValueError("packaged program revision mismatch")
        for screen in SCREENS:
            if not (base / screen).read_bytes().startswith(b"\x89PNG\r\n\x1a\n"):
                raise ValueError("invalid screenshot: " + screen)
        slide = base / next(iter(names & SLIDES))
        if slide.suffix == ".pdf":
            if not slide.read_bytes().startswith(b"%PDF-"):
                raise ValueError("invalid presentation PDF")
        else:
            with ZipFile(slide) as ppt:
                if "ppt/presentation.xml" not in ppt.namelist():
                    raise ValueError("invalid presentation PPTX")
        results = base / "results"
        report = read(results / "fingerprint.json")
        if report["dataset"] != "assignment":
            raise ValueError("fixture or demo package")
        if set(report["fields"]) != set(METRICS) or any(
            field["status"] not in {"MEASURED", "NOT_APPLICABLE"}
            for field in report["fields"].values()
        ):
            raise ValueError("incomplete ZIP fingerprint")
        rebuilt = base / "rebuilt"
        day = report["fields"]["comparison"]["value"]["local_date"]
        derived = build(
            results,
            report["run_id"],
            rebuilt,
            report["pass_id"],
            day,
            "assignment",
            project=base,
        )
        release(rebuilt, derived)
        expected = {
            str(p.relative_to(rebuilt)): file_hash(p)
            for p in rebuilt.rglob("*")
            if p.is_file()
        }
        actual = {
            k[len("results/") :]: v
            for k, v in inventory.items()
            if k.startswith("results/")
        }
        if expected != actual:
            raise ValueError("ZIP results disagree with linked evidence")
    return len(names)


def assemble(project, root, run, output, pass_id=None, day=None):
    if output.suffix.lower() != ".zip":
        raise ValueError("output must be a ZIP file")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        work = Path(tmp)
        results = work / "results"
        report = build(root, run, results, pass_id, day, "assignment", project=project)
        release(results, report)
        slides = [p for p in SLIDES if (project / p).is_file()]
        if len(slides) != 1:
            raise ValueError(
                "provide one unified docs/submission/presentation.pdf or .pptx"
            )
        files = {n: project / n for n in runtime_files() | DOCS | SCREENS | set(slides)}
        files.update(
            {str(p.relative_to(work)): p for p in results.rglob("*") if p.is_file()}
        )
        archive = work / "submission.zip"
        with ZipFile(archive, "w", compression=ZIP_DEFLATED) as z:
            inventory = {}
            for name, file in sorted(files.items()):
                if not file.is_file() or file.is_symlink():
                    raise ValueError("missing package component: " + name)
                z.write(file, name)
                inventory[name] = file_hash(file)
            revision = (packaged_revision(inventory) + "\n").encode()
            z.writestr("REVISION", revision)
            inventory["REVISION"] = hashlib.sha256(revision).hexdigest()
            z.writestr("inventory.json", json.dumps(inventory, indent=2))
        validate_zip(archive)
        os.replace(archive, output)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--validate", type=Path, metavar="ZIP")
    mode.add_argument("--run-id")
    p.add_argument("--reports-root", type=Path, default=Path("reports"))
    p.add_argument("--pass-id")
    p.add_argument("--local-date")
    p.add_argument("--output", type=Path)
    a = p.parse_args()
    if a.validate:
        print(f"Verified {validate_zip(a.validate)} archive members")
    else:
        out = a.output or a.reports_root / identifier(a.run_id) / "submission.zip"
        assemble(PROJECT, a.reports_root, a.run_id, out, a.pass_id, a.local_date)
        print(out)


if __name__ == "__main__":
    main()
