import ast
import shutil
from pathlib import Path

ROOT = Path.cwd().resolve()
SRC = ROOT / "03_src"

if ROOT.name != "SMART_ENERGY_BIGDATA":
    raise RuntimeError("Invalid project root")

backup_pointer = (
    ROOT.parent
    / "SMART_ENERGY_BIGDATA_BACKUPS"
    / "latest_backup.txt"
)

backup = Path(
    backup_pointer.read_text(
        encoding="utf-8-sig"
    ).strip()
)

if not (
    backup / "repository.bundle"
).is_file():
    raise RuntimeError("Backup required")

if not (
    backup / "SMART_ENERGY_BIGDATA_v1.0.0.zip"
).is_file():
    raise RuntimeError("V1 archive required")

archive = backup / "removed_legacy_code"

specifications = [
    {
        "old": "generator/generate_readings.py",
        "new": "generator/reading_engine.py",
        "functions": {
            "generate_meter_readings"
        }
    },
    {
        "old": "generator/generate_reference.py",
        "new": "generator/reference_rules.py",
        "functions": {
            "generate_tariffs"
        }
    },
    {
        "old": "batch/bronze_ingestion.py",
        "new": "batch/bronze_rules.py",
        "functions": {
            "validate_schema"
        }
    },
    {
        "old": "batch/cost_engine.py",
        "new": "batch/cost_rules.py",
        "functions": {
            "aggregate_cost"
        }
    }
]

replacements = {
    "generator.reading_engine":
        "generator.reading_engine",

    "generator.reference_rules":
        "generator.reference_rules",

    "batch.bronze_rules":
        "batch.bronze_rules",

    "batch.cost_rules":
        "batch.cost_rules"
}

legacy_files = [
    "03_src/batch/business_aggregation.py",
    "03_src/batch/consumption_engine.py",
    "03_src/batch/data_quality.py",
    "03_src/batch/anomaly_detection.py",
    "03_src/batch/explore_execution_plan.py",
    "03_src/batch/explore_readings.py",
    "03_src/batch/test_partition_pruning.py"
]

planned = {}
removed = set()

# 01. Prepare shared modules

for spec in specifications:

    source = SRC / spec["old"]
    target = SRC / spec["new"]

    if not source.is_file():
        raise FileNotFoundError(source)

    if target.exists():
        raise FileExistsError(target)

    original = source.read_text(
        encoding="utf-8-sig"
    )

    tree = ast.parse(original)

    kept = []
    found = set()

    for node in tree.body:

        if isinstance(node, ast.FunctionDef):

            if node.name in spec["functions"]:

                kept.append(node)
                found.add(node.name)

        elif isinstance(node, ast.ClassDef):

            kept.append(node)

        elif isinstance(node, ast.If):

            # Remove old CLI entry point.
            if "__main__" in ast.unparse(node.test):
                continue

            kept.append(node)

        else:

            kept.append(node)

    if found != spec["functions"]:

        raise RuntimeError(
            f"Required functions missing: {source}"
        )

    new_tree = ast.Module(
        body=kept,
        type_ignores=[]
    )

    new_content = (
        '"""Shared implementation used by V2."""\n\n'
        + ast.unparse(new_tree)
        + "\n"
    )

    compile(
        new_content,
        str(target),
        "exec"
    )

    planned[target] = new_content

    removed.add(source)

# 02. Archive replaced local pipelines

for relative in legacy_files:

    path = ROOT / relative

    if path.is_file():

        removed.add(path)

# 03. Update all Python imports

for folder in [
    "03_src",
    "05_dashboard",
    "06_tests",
    "07_scripts"
]:

    for path in (ROOT / folder).rglob("*.py"):

        if path in removed:
            continue

        if "__pycache__" in path.parts:
            continue

        text = path.read_text(
            encoding="utf-8-sig"
        )

        updated = text

        for old, new in replacements.items():

            updated = updated.replace(
                old,
                new
            )

        if updated != text:

            planned[path] = updated

# 04. Validate proposed Python files

for path, content in planned.items():

    compile(
        content,
        str(path),
        "exec"
    )

    print(
        "[VALIDATED]",
        path.relative_to(ROOT)
    )

# 05. Check imports in all surviving Python files

removed_modules = {
    ".".join(
        path.relative_to(SRC)
        .with_suffix("")
        .parts
    )
    for path in removed
}

for folder in ["03_src", "05_dashboard", "06_tests", "07_scripts"]:

    for path in (ROOT / folder).rglob("*.py"):

        if path in removed:
            continue

        content = planned.get(path)

        if content is None:

            content = path.read_text(
                encoding="utf-8-sig"
            )

        tree = ast.parse(content)

        for node in ast.walk(tree):

            if isinstance(node, ast.ImportFrom):

                if node.module in removed_modules:

                    raise RuntimeError(
                        f"Legacy import: {path}: "
                        f"{node.module}"
                    )

            if isinstance(node, ast.Import):

                for name in node.names:

                    if name.name in removed_modules:

                        raise RuntimeError(
                            f"Legacy import: {path}: "
                            f"{name.name}"
                        )

# 06. Backup every affected source before writing

for path in removed | set(planned):

    if not path.exists():
        continue

    destination = (
        archive / path.relative_to(ROOT)
    )

    destination.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    shutil.copy2(
        path,
        destination
    )

    if path.read_bytes() != destination.read_bytes():

        raise RuntimeError(
            f"Backup mismatch: {path}"
        )

# 07. Apply validated source changes

for path, content in planned.items():

    path.write_text(
        content,
        encoding="utf-8"
    )

    print(
        "[UPDATED]",
        path.relative_to(ROOT)
    )

# 08. Remove archived V1 source files

for path in sorted(removed):

    path.unlink()

    print(
        "[ARCHIVED]",
        path.relative_to(ROOT)
    )

print("Updated files:", len(planned))
print("Archived files:", len(removed))
print("Archive directory:", archive)
print("V2_SHARED_MODULE_REFACTOR_PASS")
