"""Upload local sample subdirectories to a Unity Catalog Managed Volume."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from databricks.sdk import WorkspaceClient


def upload_directory_tree(
    client: WorkspaceClient,
    *,
    source_dir: Path,
    catalog: str,
    schema: str,
    volume: str,
) -> list[str]:
    """Upload non-hidden files under data subdirectories to /Volumes/{catalog}/{schema}/{volume}.

    Files directly inside source_dir (such as data/samples/README.md) are intentionally
    skipped so Auto Loader and AI extraction directories contain data inputs only.
    """
    if not source_dir.is_dir():
        raise FileNotFoundError(f"Sample source directory does not exist: {source_dir}")

    files_to_upload = [
        path
        for subdir in sorted(source_dir.iterdir())
        if subdir.is_dir() and not subdir.name.startswith(".")
        for path in sorted(subdir.rglob("*"))
        if path.is_file()
        and not any(part.startswith(".") for part in path.relative_to(source_dir).parts)
    ]
    if not files_to_upload:
        raise ValueError(f"No uploadable sample files found under {source_dir}")

    def _upload_one(local_file: Path) -> str:
        rel_posix = local_file.relative_to(source_dir).as_posix()
        remote_path = f"/Volumes/{catalog}/{schema}/{volume}/{rel_posix}"
        client.files.upload_from(
            file_path=remote_path,
            source_path=str(local_file),
            overwrite=True,
        )
        return remote_path

    with ThreadPoolExecutor(max_workers=min(4, len(files_to_upload))) as pool:
        uploaded_paths = list(pool.map(_upload_one, files_to_upload))

    return sorted(uploaded_paths)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for uploading local data/samples folders into a UC Volume."""
    parser = argparse.ArgumentParser(
        description="Upload sample data folders to Unity Catalog Volume"
    )
    parser.add_argument("--source-dir", type=Path, default=Path("data/samples"))
    parser.add_argument("--catalog", default="insureops_dev")
    parser.add_argument("--schema", default="underwriting")
    parser.add_argument("--volume", default="raw_landing")
    parser.add_argument("--profile", default=None)
    args = parser.parse_args(argv)

    client = WorkspaceClient(profile=args.profile) if args.profile else WorkspaceClient()
    uploaded = upload_directory_tree(
        client,
        source_dir=args.source_dir,
        catalog=args.catalog,
        schema=args.schema,
        volume=args.volume,
    )
    print(
        f"Uploaded {len(uploaded)} file(s) to /Volumes/{args.catalog}/{args.schema}/{args.volume}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
