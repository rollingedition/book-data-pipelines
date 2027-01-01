"""The dbt project as of a chapter: the chapter folders laid over one another, in order.

`dbt/NN-chapter-id/` holds only the files that chapter adds or changes, each one whole, so a reader sees the
project as that chapter has it. `make_project` copies the folders into the run's work folder: the book folder may be
read-only, and dbt writes its own files beside the project.
"""
import shutil
from pathlib import Path

DBT = Path(__file__).resolve().parent.parent / "dbt"


def layers(chapter):
    """The folders that make the project as of `chapter` (a number). Chapter 1 is the rough project, which stands
    alone; from chapter 3 on, folders 03 up to the chapter, in order (folders for chapters 2 and 9 are not needed)."""
    if chapter == 1:
        return [DBT / "01-build-the-refill-pipeline"]
    return [p for p in sorted(DBT.iterdir())
            if p.is_dir() and p.name[:2].isdigit() and 3 <= int(p.name[:2]) <= chapter]


def make_project(work, chapter, fault=None):
    """Build the project in `work/project` and return its path.

    `fault` names a folder under a chapter's own `faults/`, as '04-test-data-and-logic/faults/repeated-join'.
    Its files are laid on last, over the chapter's project, when an example plants that fault."""
    dest = Path(work) / "project"
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    sources = list(layers(chapter))
    if fault:
        if not (DBT / fault).is_dir():
            raise FileNotFoundError(f"no fault folder dbt/{fault}")
        sources.append(DBT / fault)
    for folder in sources:
        for path in sorted(folder.rglob("*")):
            if "faults" in path.relative_to(folder).parts or path.is_dir():
                continue
            target = dest / path.relative_to(folder)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, target)
    return dest
