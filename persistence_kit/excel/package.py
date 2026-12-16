import posixpath
import struct
import zipfile
import zlib
from collections.abc import Callable, Iterator
from io import BytesIO
from xml.parsers import expat

from persistence_kit.excel.errors import TableReadError, TableTooLargeError

_CHUNK_BYTES = 64 * 1024
_MAX_PARTS = 10_000
_OLE2_HEADER = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
_ENCRYPTED_FLAG = 0x1
_PLAIN_COMPRESSIONS = (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)
_NAME_SEPARATOR = " "
_ZIP_ERRORS = (
    zipfile.BadZipFile,
    zlib.error,
    struct.error,
    EOFError,
    OSError,
    OverflowError,
    RuntimeError,
    ValueError,
)

StartHandler = Callable[[str, dict[str, str]], None]
EndHandler = Callable[[str], None]
TextHandler = Callable[[str], None]


def local_name(name: str) -> str:
    return name.rpartition(_NAME_SEPARATOR)[2]


def _part_name(path: str) -> str:
    return posixpath.normpath(path.replace("\\", "/")).lstrip("/").lower()


def _refuse_doctype(
    name: str, system_id: str | None, public_id: str | None, has_internal_subset: bool
) -> None:
    raise TableReadError("The workbook has XML definitions, which are not allowed")


class Package:
    """The parts of a workbook, read by pieces and never beyond a total of uncompressed bytes."""

    def __init__(self, data: bytes, max_uncompressed_bytes: int) -> None:
        if data.startswith(_OLE2_HEADER):
            raise TableReadError("The workbook has a password or is an old .xls")
        try:
            self._archive = zipfile.ZipFile(BytesIO(data))
        except _ZIP_ERRORS as exc:
            raise TableReadError("The content is not a workbook") from exc
        entries = self._archive.infolist()
        if len(entries) > _MAX_PARTS:
            raise TableTooLargeError(f"The workbook has more than {_MAX_PARTS} parts")
        self._parts = {_part_name(entry.filename): entry for entry in entries}
        self._max_bytes = max_uncompressed_bytes
        self._read_bytes = 0

    def has(self, path: str) -> bool:
        return _part_name(path) in self._parts

    def parse(
        self,
        path: str,
        *,
        start: StartHandler,
        end: EndHandler | None = None,
        text: TextHandler | None = None,
    ) -> None:
        parser = expat.ParserCreate(namespace_separator=_NAME_SEPARATOR)
        parser.SetParamEntityParsing(expat.XML_PARAM_ENTITY_PARSING_NEVER)
        parser.buffer_text = True
        parser.StartDoctypeDeclHandler = _refuse_doctype
        parser.StartElementHandler = start
        if end is not None:
            parser.EndElementHandler = end
        if text is not None:
            parser.CharacterDataHandler = text
        try:
            for chunk in self._chunks(path):
                parser.Parse(chunk, False)
            parser.Parse(b"", True)
        except expat.ExpatError as exc:
            raise TableReadError(f"The workbook part {path!r} is damaged") from exc

    def _chunks(self, path: str) -> Iterator[bytes]:
        entry = self._parts.get(_part_name(path))
        if entry is None:
            raise TableReadError(f"The workbook has no part {path!r}")
        if entry.flag_bits & _ENCRYPTED_FLAG or entry.compress_type not in _PLAIN_COMPRESSIONS:
            raise TableReadError(f"The workbook part {path!r} cannot be opened")
        try:
            with self._archive.open(entry) as part:
                while chunk := part.read(_CHUNK_BYTES):
                    self._count(len(chunk))
                    yield chunk
        except TableReadError:
            raise
        except _ZIP_ERRORS as exc:
            raise TableReadError(f"The workbook part {path!r} is damaged") from exc

    def _count(self, size: int) -> None:
        self._read_bytes += size
        if self._read_bytes > self._max_bytes:
            raise TableTooLargeError(
                f"The workbook takes more than {self._max_bytes} bytes uncompressed"
            )


def relationships(package: Package, path: str) -> dict[str, tuple[str, str]]:
    """Return the type and the resolved target of each relationship of a part, by its id."""
    folder, name = posixpath.split(path)
    rels_path = posixpath.join(folder, "_rels", f"{name}.rels")
    found: dict[str, tuple[str, str]] = {}
    if not package.has(rels_path):
        return found

    def start(element: str, attributes: dict[str, str]) -> None:
        if local_name(element) != "Relationship" or attributes.get("TargetMode") == "External":
            return
        target = posixpath.normpath(posixpath.join("/", folder, attributes.get("Target", "")))
        kind = attributes.get("Type", "").rpartition("/")[2]
        found[attributes.get("Id", "")] = (kind, target.lstrip("/"))

    package.parse(rels_path, start=start)
    return found
