import re
from dataclasses import dataclass
from operator import itemgetter

from persistence_kit.excel.errors import TableReadError
from persistence_kit.excel.limits import (
    DEFAULT_MAX_COLUMNS,
    check_column,
    check_row,
    check_text,
    rectangular,
    validate_limits,
)
from persistence_kit.excel.number_formats import (
    NumberKind,
    iso_value,
    kind_of_format,
    number_value,
)
from persistence_kit.excel.package import Package, local_name, relationships
from persistence_kit.excel.sheet import CellValue

DEFAULT_MAX_UNCOMPRESSED_BYTES = 64 * 1024 * 1024

_DEFAULT_WORKBOOK = "xl/workbook.xml"
_REFERENCE = re.compile(r"([A-Za-z]{1,3})(\d{1,7})")
_ROW_NUMBER = re.compile(r"\d{1,7}")
_INDEX = re.compile(r"\d{1,9}")
_ESCAPED_CHAR = re.compile(r"_x([0-9A-Fa-f]{4})_")
_UNUSABLE_CHAR = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")
_TRUE_VALUES = ("1", "true", "on")


@dataclass(frozen=True, slots=True)
class _SharedText:
    index: int


@dataclass(slots=True)
class _Workbook:
    path: str
    sheets: list[str]
    uses_1904: bool


class _TextCollector:
    def __init__(self) -> None:
        self._parts: list[str] = []
        self._length = 0

    def add(self, text: str) -> None:
        self._length += len(text)
        check_text(self._length)
        self._parts.append(text)

    def take(self) -> str:
        text = "".join(self._parts)
        self._parts = []
        self._length = 0
        return text


def _escaped_char(match: re.Match[str]) -> str:
    return _UNUSABLE_CHAR.sub("", chr(int(match[1], 16)))


def _unescaped(text: str) -> str:
    if "_x" not in text:
        return text
    return _ESCAPED_CHAR.sub(_escaped_char, text)


def _column_number(letters: str) -> int:
    number = 0
    for letter in letters.upper():
        number = number * 26 + ord(letter) - 64
    return number


def _index(text: str) -> int:
    cleaned = text.strip()
    if not _INDEX.fullmatch(cleaned):
        raise TableReadError("The workbook has a damaged reference")
    return int(cleaned)


def _workbook_path(package: Package) -> str:
    for kind, target in relationships(package, "").values():
        if kind == "officeDocument":
            return target
    return _DEFAULT_WORKBOOK


def _read_workbook(package: Package) -> _Workbook:
    path = _workbook_path(package)
    workbook = _Workbook(path=path, sheets=[], uses_1904=False)
    visible: list[str] = []

    def start(name: str, attributes: dict[str, str]) -> None:
        element = local_name(name)
        if element == "workbookPr":
            workbook.uses_1904 = attributes.get("date1904", "").lower() in _TRUE_VALUES
        elif element == "sheet" and attributes.get("state", "visible") == "visible":
            visible.extend(value for key, value in attributes.items() if key.endswith(" id"))

    package.parse(path, start=start)
    targets = relationships(package, path)
    workbook.sheets = [
        targets[identifier][1]
        for identifier in visible
        if identifier in targets and targets[identifier][0] == "worksheet"
    ]
    return workbook


def _related_part(package: Package, workbook: _Workbook, kind: str) -> str | None:
    for found, target in relationships(package, workbook.path).values():
        if found == kind and package.has(target):
            return target
    return None


def _read_number_kinds(package: Package, workbook: _Workbook) -> list[NumberKind]:
    path = _related_part(package, workbook, "styles")
    if path is None:
        return []
    codes: dict[int, str] = {}
    format_ids: list[int] = []
    inside_cell_formats = False

    def start(name: str, attributes: dict[str, str]) -> None:
        nonlocal inside_cell_formats
        element = local_name(name)
        if element == "numFmt":
            codes[_index(attributes.get("numFmtId", ""))] = attributes.get("formatCode", "")
        elif element == "cellXfs":
            inside_cell_formats = True
        elif element == "xf" and inside_cell_formats:
            format_ids.append(_index(attributes.get("numFmtId", "0")))

    def end(name: str) -> None:
        nonlocal inside_cell_formats
        if local_name(name) == "cellXfs":
            inside_cell_formats = False

    package.parse(path, start=start, end=end)
    kinds = {
        format_id: kind_of_format(format_id, codes.get(format_id)) for format_id in set(format_ids)
    }
    return [kinds[format_id] for format_id in format_ids]


class _SharedTextReader:
    def __init__(self, wanted: set[int]) -> None:
        self.texts: dict[int, str] = {}
        self._wanted = wanted
        self._index = -1
        self._phonetic = 0
        self._reading = False
        self._text = _TextCollector()

    def start(self, name: str, attributes: dict[str, str]) -> None:
        element = local_name(name)
        if element == "si":
            self._index += 1
        elif element == "rPh":
            self._phonetic += 1
        elif element == "t":
            self._reading = not self._phonetic and self._index in self._wanted

    def end(self, name: str) -> None:
        element = local_name(name)
        if element == "t":
            self._reading = False
        elif element == "rPh":
            self._phonetic -= 1
        elif element == "si" and self._index in self._wanted:
            self.texts[self._index] = _unescaped(self._text.take())

    def text(self, text: str) -> None:
        if self._reading:
            self._text.add(text)


class _SheetReader:
    def __init__(
        self, kinds: list[NumberKind], uses_1904: bool, max_rows: int, max_columns: int
    ) -> None:
        self.cells: dict[tuple[int, int], CellValue | _SharedText] = {}
        self._kinds = kinds
        self._uses_1904 = uses_1904
        self._max_rows = max_rows
        self._max_columns = max_columns
        self._row = 0
        self._column = 0
        self._type = "n"
        self._style = 0
        self._phonetic = 0
        self._in_cell = False
        self._reading = False
        self._text = _TextCollector()

    def start(self, name: str, attributes: dict[str, str]) -> None:
        element = local_name(name)
        if element == "c":
            self._start_cell(attributes)
        elif element == "row":
            self._start_row(attributes)
        elif element == "rPh":
            self._phonetic += 1
        elif element in ("v", "t"):
            self._reading = self._in_cell and not self._phonetic

    def end(self, name: str) -> None:
        element = local_name(name)
        if element in ("v", "t"):
            self._reading = False
        elif element == "c":
            self._end_cell()
        elif element == "rPh":
            self._phonetic -= 1

    def text(self, text: str) -> None:
        if self._reading:
            self._text.add(text)

    def _start_row(self, attributes: dict[str, str]) -> None:
        number = attributes.get("r")
        if number is None:
            self._row += 1
        elif _ROW_NUMBER.fullmatch(number) and int(number):
            self._row = int(number)
        else:
            raise TableReadError("The workbook has a damaged row")
        self._column = 0

    def _start_cell(self, attributes: dict[str, str]) -> None:
        reference = attributes.get("r")
        if reference is None:
            self._column += 1
        else:
            match = _REFERENCE.fullmatch(reference)
            if match is None or not int(match[2]):
                raise TableReadError("The workbook has a damaged cell")
            self._column = _column_number(match[1])
            self._row = int(match[2])
        self._type = attributes.get("t", "n")
        self._style = _index(attributes.get("s", "0"))
        self._in_cell = True

    def _end_cell(self) -> None:
        self._in_cell = False
        value = self._value(self._text.take())
        if value is None or value == "":
            return
        check_row(self._row, self._max_rows)
        check_column(self._column, self._max_columns)
        self.cells[self._row, self._column] = value

    def _value(self, text: str) -> CellValue | _SharedText:
        if not text or self._type == "e":
            return None
        if self._type == "s":
            return _SharedText(_index(text))
        if self._type in ("str", "inlineStr"):
            return _unescaped(text)
        if self._type == "b":
            return text.strip().lower() in _TRUE_VALUES
        if self._type == "d":
            return iso_value(text)
        kind = self._kinds[self._style] if self._style < len(self._kinds) else NumberKind.NUMBER
        return number_value(text, kind, self._uses_1904)


def _with_shared_texts(
    package: Package, workbook: _Workbook, cells: dict[tuple[int, int], CellValue | _SharedText]
) -> dict[tuple[int, int], CellValue]:
    wanted = {value.index for value in cells.values() if isinstance(value, _SharedText)}
    texts: dict[int, str] = {}
    if wanted:
        path = _related_part(package, workbook, "sharedStrings")
        if path is None:
            raise TableReadError("The workbook has no shared texts")
        reader = _SharedTextReader(wanted)
        package.parse(path, start=reader.start, end=reader.end, text=reader.text)
        texts = reader.texts
        if wanted - texts.keys():
            raise TableReadError("The workbook has a damaged reference")
    resolved = {
        position: texts[value.index] if isinstance(value, _SharedText) else value
        for position, value in cells.items()
    }
    return {position: value for position, value in resolved.items() if value != ""}


def _table(cells: dict[tuple[int, int], CellValue]) -> list[list[CellValue]]:
    rows: list[list[CellValue]] = [[] for _ in range(max((row for row, _ in cells), default=0))]
    for (row_number, column), value in sorted(cells.items(), key=itemgetter(0)):
        row = rows[row_number - 1]
        row.extend([None] * (column - len(row) - 1))
        row.append(value)
    return rectangular(rows, None)


def read_xlsx(
    data: bytes,
    *,
    max_rows: int,
    max_columns: int = DEFAULT_MAX_COLUMNS,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
) -> list[list[CellValue]]:
    validate_limits(max_rows, max_columns)
    package = Package(data, max_uncompressed_bytes)
    workbook = _read_workbook(package)
    kinds = _read_number_kinds(package, workbook)
    for path in workbook.sheets:
        reader = _SheetReader(kinds, workbook.uses_1904, max_rows, max_columns)
        package.parse(path, start=reader.start, end=reader.end, text=reader.text)
        cells = _with_shared_texts(package, workbook, reader.cells)
        if cells:
            return _table(cells)
    return []
