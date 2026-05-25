"""
One-off migration: convert any absolute paths in the DB (download_path,
transcript_path, transcript_chunks.audio_path) to the new RELATIVE format.

Run once after the relative-path refactor:
    py -3 scripts/migrate_paths.py

Safe to re-run — paths that are already relative are left alone.
"""
import sqlite3
from pathlib import Path

DB = "data/videos.db"

# Bases we know videos came from. We try each. Anything that doesn't match
# is left alone (likely already relative, or from a different environment).
DOWNLOAD_BASES = [
    "/app/data/downloads/",
    str(Path("data/downloads").resolve()).replace("\\", "/") + "/",
]
TRANSCRIPT_BASES = [
    "/app/data/transcripts/",
    str(Path("data/transcripts").resolve()).replace("\\", "/") + "/",
]
AUDIO_BASES = [
    "/app/data/audio_chunks/",
    str(Path("data/audio_chunks").resolve()).replace("\\", "/") + "/",
]


def to_relative(value: str, bases: list[str]) -> str:
    if not value:
        return value
    v = value.replace("\\", "/")
    for base in bases:
        if v.startswith(base):
            return v[len(base):]
    return value  # leave as-is — already relative, or unknown base


def main() -> None:
    conn = sqlite3.connect(DB)
    conn.row_factory = sqlite3.Row

    for col, bases in (("download_path", DOWNLOAD_BASES), ("transcript_path", TRANSCRIPT_BASES)):
        rows = conn.execute(f"SELECT id, {col} FROM videos WHERE {col} IS NOT NULL").fetchall()
        for r in rows:
            new = to_relative(r[col], bases)
            if new != r[col]:
                conn.execute(f"UPDATE videos SET {col} = ? WHERE id = ?", (new, r["id"]))
                print(f"  videos.id={r['id']:>4} {col}: {r[col]!r} -> {new!r}")

    rows = conn.execute("SELECT id, audio_path FROM transcript_chunks WHERE audio_path IS NOT NULL").fetchall()
    for r in rows:
        new = to_relative(r["audio_path"], AUDIO_BASES)
        if new != r["audio_path"]:
            conn.execute("UPDATE transcript_chunks SET audio_path = ? WHERE id = ?", (new, r["id"]))
            print(f"  chunks.id={r['id']} audio_path: {r['audio_path']!r} -> {new!r}")

    conn.commit()
    print("done")


if __name__ == "__main__":
    main()
