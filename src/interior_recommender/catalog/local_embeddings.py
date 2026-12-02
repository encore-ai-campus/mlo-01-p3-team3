"""Re-embed a file catalog snapshot with the configured local embedding model (no external API).

Layers in this module:
- ``plan``: pure grouping of snapshot rows by unique image file (unit-tested).
- ``reembed``: use case; reads the source snapshot, embeds each unique image once through the
  local adapter in batches, links images and writes products.json / vectors.npy / manifest.json.
- ``main``: CLI parsing only.

The source snapshot is read-only. Images are hard-linked into the new snapshot (copied when the
filesystem cannot link), so ``ProductIndex.load`` and ``local_seed`` see the same layout.
"""
import argparse
import json
import os
import shutil
import time
from pathlib import Path

import numpy as np

from ..adapters.open_clip import OpenClipAdapter, is_local_embedding
from ..assets import checksum, read_json, write_json
from ..config import Settings
from ..pipeline import now

CONTRACT = "local-embedding-snapshot-v1"


def plan(rows):
    """Map each unique image checksum to every file path holding it and every row index that uses it.

    Exported catalogs may store identical bytes under several paths; the image is embedded once and
    every referenced path is kept in the new snapshot.
    """
    images = {}
    for n, row in enumerate(rows):
        entry = images.setdefault(row["image_checksum"], {"images": [], "rows": []})
        if row["image"] not in entry["images"]:
            entry["images"].append(row["image"])
        entry["rows"].append(n)
    return images


def link(source, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(source, target)
    except OSError:
        shutil.copy2(source, target)


def reembed(source_dir, output_dir, settings, *, adapter=None, batch_size=32, progress=print):
    source_dir, output_dir = Path(source_dir).resolve(), Path(output_dir).resolve()
    if not is_local_embedding(settings.embedding_model):
        raise ValueError("Re-embedding without API calls requires a local open_clip embedding model")
    staging = output_dir.with_name(output_dir.name + ".partial")
    if output_dir.exists() or staging.exists():
        # A leftover .partial may be another run's or the user's data: never delete it implicitly.
        raise ValueError("Output snapshot or its .partial staging directory already exists; choose a new directory")
    data = read_json(source_dir / "products.json")
    rows = data["products"]
    images = plan(rows)
    adapter = adapter or OpenClipAdapter(settings)
    matrix = np.zeros((len(rows), settings.dimension), dtype=np.float32)
    started = time.monotonic()
    try:
        ordered = sorted(images.items())
        for start in range(0, len(ordered), batch_size):
            group, blobs = ordered[start:start + batch_size], []
            for digest, entry in group:
                for image in entry["images"]:
                    raw = (source_dir / image).read_bytes()
                    if checksum(raw) != digest:
                        raise ValueError("Source image checksum mismatch: " + image)
                blobs.append(raw)
            vectors = np.asarray(adapter.embed_batch(blobs), dtype=np.float32)
            if vectors.shape != (len(group), settings.dimension) or not np.isfinite(vectors).all():
                raise ValueError("Embedding has an unexpected shape or non-finite values")
            vectors /= np.linalg.norm(vectors, axis=1, keepdims=True)
            for (_, entry), values in zip(group, vectors):
                matrix[entry["rows"]] = values
                for image in entry["images"]:
                    link(source_dir / image, staging / image)
            progress(f"[{start + len(group)}/{len(ordered)}] embedded")
        seconds = round(time.monotonic() - started, 1)
        np.save(staging / "vectors.npy", matrix, allow_pickle=False)
        vectors_checksum = checksum((staging / "vectors.npy").read_bytes())
        output = {**data, "embedding_model": settings.embedding_model, "dimension": settings.dimension,
                  "preprocessing_version": settings.preprocessing_version, "vectors_file": "vectors.npy",
                  "vectors_checksum": vectors_checksum}
        write_json(staging / "products.json", output)
        # Snapshots carry a manifest; catalogs from catalog.export do not.
        source_manifest = read_json(source_dir / "manifest.json") if (source_dir / "manifest.json").is_file() else {}
        manifest = {"contract": CONTRACT, "created_at": now(), "test_only": data.get("test_only", True),
                    "source_snapshot": str(source_dir), "source_contract": source_manifest.get("contract"),
                    "source_products_checksum": checksum((source_dir / "products.json").read_bytes()),
                    "embedding_model": settings.embedding_model, "dimension": settings.dimension,
                    "preprocessing_version": settings.preprocessing_version, "api_calls": 0,
                    "products": len(rows), "unique_images": len(images), "embedding_seconds": seconds,
                    "files": {name: checksum((staging / name).read_bytes()) for name in ("products.json", "vectors.npy")}}
        write_json(staging / "manifest.json", manifest)
        staging.rename(output_dir)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    finally:
        adapter.close()
    return {"output_dir": str(output_dir), "products": len(rows), "unique_images": len(images),
            "embedding_seconds": seconds, "api_calls": 0}


def main(argv=None):
    parser = argparse.ArgumentParser(description="파일 카탈로그 snapshot을 로컬 임베딩 모델로 다시 임베딩(API 호출 없음)")
    parser.add_argument("--source", required=True, help="원본 snapshot 폴더(products.json, manifest.json, images/)")
    parser.add_argument("--output", required=True, help="새 snapshot 폴더(없어야 함)")
    args = parser.parse_args(argv)
    print(json.dumps(reembed(args.source, args.output, Settings.from_env()), ensure_ascii=False))


if __name__ == "__main__":
    main()
