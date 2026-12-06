import hashlib
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from zipfile import ZipFile

from batch.ingest import acquire, inventory


class ArchiveTests(TestCase):
    def test_resume_and_checksum_reuse(self):
        with TemporaryDirectory() as folder:
            data = BytesIO()
            with ZipFile(data, "w") as archive:
                archive.writestr("part.csv", "a,b\n")
            blob = data.getvalue()
            path = Path(folder) / "month.zip"
            path.with_suffix(".partial").write_bytes(blob[:20])
            response = BytesIO(blob[20:])
            response.status = 206
            response.headers = {
                "Content-Range": f"bytes 20-{len(blob) - 1}/{len(blob)}"
            }
            with patch("urllib.request.urlopen", return_value=response) as fetch:
                checksum = acquire(path, "https://example.org/month.zip")
                self.assertEqual(
                    fetch.call_args.args[0].get_header("Range"), "bytes=20-"
                )
                self.assertEqual(checksum, hashlib.sha256(blob).hexdigest())
                self.assertEqual(
                    acquire(path, "https://example.org/month.zip"), checksum
                )
                self.assertEqual(fetch.call_count, 1)

    def test_seven_month_inventory_and_gap(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            for month in range(1, 8):
                stem = f"2025{month:02}-citibike-tripdata"
                path = root / (stem + ".zip")
                with ZipFile(path, "w") as archive:
                    for index in (1, 2):
                        archive.writestr(f"{stem}_{index}.csv", "a,b\n")
                    archive.writestr(f"__MACOSX/._{stem}.csv", "metadata")
                path.with_suffix(".sha256").write_text(
                    hashlib.sha256(path.read_bytes()).hexdigest()
                )
            parts, archives = inventory("assignment", root)
            self.assertEqual(
                (len(parts), len(archives), sum(p[3] for p in parts)), (14, 7, 56)
            )
            with ZipFile(path, "a") as archive:
                archive.writestr(f"{stem}_4.csv", "a,b\n")
            path.with_suffix(".sha256").write_text(
                hashlib.sha256(path.read_bytes()).hexdigest()
            )
            with self.assertRaisesRegex(ValueError, "incomplete CSV"):
                inventory("assignment", root)
