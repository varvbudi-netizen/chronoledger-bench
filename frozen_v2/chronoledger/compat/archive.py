"""Portable, checksummed partition backup for offline restore into an empty VFS."""

from __future__ import annotations

from base64 import b64decode, b64encode
from dataclasses import dataclass
from hashlib import sha256
from pathlib import PurePosixPath

from ..types import ValidationError, WalCorruptionError
from ..vfs import FaultyVFS, PartitionedVFS
from .formats import check_format, natural, parse, seal, unseal


def _walk(fs, path="/"):
    for name in fs.listdir(path):
        child = f"{path.rstrip('/')}/{name}"
        if fs.is_file(child):
            yield child
        else:
            yield from _walk(fs, child)


def _paths(files):
    for path in files:
        p = PurePosixPath(path)
        if (
            p.as_posix() != path
            or not path.startswith("/")
            or path.startswith("//")
            or ".." in p.parts
        ):
            raise WalCorruptionError("Invalid archive path")
        if path == "/replication.json":
            continue
        if p.parent.as_posix() == "/wal" and p.name.endswith(".wal"):
            continue
        if p.parent.as_posix() == "/snapshots" and p.name.endswith(".json"):
            continue
        raise WalCorruptionError("Unexpected archive member")


@dataclass(frozen=True)
class Archive:
    partition: str
    tenants: tuple[str, ...]
    floor: int
    epoch: int
    lsn: int
    committed: int
    files: dict[str, bytes]

    @classmethod
    def capture(cls, node):
        image = node.vfs.crash_clone()
        files = {}
        for path in _walk(image):
            if path.endswith(".tmp"):
                continue
            files[path] = image.read_bytes(path)
        archive = cls(
            node.partition_id,
            node.tenants,
            node.format_floor,
            node.epoch,
            node.current_lsn,
            node.control.committed,
            files,
        )
        archive.verify()
        return archive

    def encode(self):
        files = {}
        for path, data in self.files.items():
            files[path] = {
                "data": b64encode(data).decode("ascii"),
                "sha256": sha256(data).hexdigest(),
            }
        return seal(
            {
                "partition": self.partition,
                "tenants": self.tenants,
                "format_version": self.floor,
                "format_floor": self.floor,
                "epoch": self.epoch,
                "lsn": self.lsn,
                "committed": self.committed,
                "files": files,
            }
        )

    @classmethod
    def decode(cls, raw):
        data = parse(raw)
        _, floor = check_format(data)
        data = unseal(data)
        files = {}
        try:
            for path, member in data["files"].items():
                body = b64decode(member["data"], validate=True)
                if sha256(body).hexdigest() != member["sha256"]:
                    raise WalCorruptionError("Archive member checksum mismatch")
                files[path] = body
            archive = cls(
                data["partition"],
                tuple(data["tenants"]),
                floor,
                natural(data["epoch"], "epoch", 1),
                natural(data["lsn"], "lsn"),
                natural(data["committed"], "committed"),
                files,
            )
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            raise WalCorruptionError("Malformed archive manifest") from exc
        archive.verify()
        return archive

    def _materialize(self, volume):
        directories = set()
        for path, body in sorted(self.files.items()):
            parent = str(PurePosixPath(path).parent)
            volume.mkdir(parent)
            volume.write_bytes(path, body)
            volume.fsync(path)
            directories.add(parent)
        for directory in sorted(directories):
            volume.fsync_dir(directory)

    def verify(self):
        from ..api import ChronoNode
        from ..repl.control import Progress

        _paths(self.files)
        if (
            self.committed > self.lsn
            or not self.tenants
            or len(self.tenants) != len(set(self.tenants))
        ):
            raise WalCorruptionError("Invalid backup metadata")
        scratch = FaultyVFS()
        self._materialize(scratch)
        node = ChronoNode(scratch, tenants=self.tenants, epoch=self.epoch)
        node.recover()
        progress = Progress.read(node)
        if (
            progress.epoch != self.epoch
            or node.format_floor != self.floor
            or node.current_lsn != self.lsn
        ):
            raise WalCorruptionError("Backup disagrees with durable log")
        for book in node.books.values():
            book.reports.audit()

    def restore(self, destination: PartitionedVFS, node_id: str):
        from ..repl.control import Progress

        self.verify()
        volume = destination.open(node_id, self.partition)
        if volume.listdir("/"):
            raise ValidationError("Restore requires an empty partition")
        self._materialize(volume)
        from ..api import ChronoNode

        node = ChronoNode(
            volume, tenants=self.tenants, epoch=self.epoch, node_id=node_id
        )
        node.recover()
        Progress(self.epoch, self.committed).write(node)
        return node.current_lsn
