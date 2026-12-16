import time
import zipfile
from datetime import date, datetime
from io import BytesIO

import pytest

from persistence_kit.excel import (
    CellValue,
    ExcelSheet,
    TableReadError,
    TableTooLargeError,
    build_xlsx,
    read_xlsx,
)

MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
STRICT = "http://purl.oclc.org/ooxml/spreadsheetml/main"
RELS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
PACKAGE = "http://schemas.openxmlformats.org/package/2006/relationships"

ROOT_RELS = (
    f'<Relationships xmlns="{PACKAGE}">'
    f'<Relationship Id="rId1" Type="{RELS}/officeDocument" Target="xl/workbook.xml"/></Relationships>'
)


def _workbook(sheets: str = '<sheet name="Hoja1" sheetId="1" r:id="rId1"/>', properties: str = "") -> str:
    return f'<workbook xmlns="{MAIN}" xmlns:r="{RELS}">{properties}<sheets>{sheets}</sheets></workbook>'


def _workbook_rels(sheet_count: int = 1, extra: str = "") -> str:
    sheets = "".join(
        f'<Relationship Id="rId{number}" Type="{RELS}/worksheet" Target="worksheets/sheet{number}.xml"/>'
        for number in range(1, sheet_count + 1)
    )
    return (
        f'<Relationships xmlns="{PACKAGE}">{sheets}'
        f'<Relationship Id="rId90" Type="{RELS}/styles" Target="/xl/styles.xml"/>'
        f'<Relationship Id="rId91" Type="{RELS}/sharedStrings" Target="sharedStrings.xml"/>{extra}</Relationships>'
    )


def _sheet(body: str, namespace: str = MAIN) -> str:
    return f'<worksheet xmlns="{namespace}"><sheetData>{body}</sheetData></worksheet>'


def _styles(*codes: str) -> str:
    formats = "".join(
        f'<numFmt numFmtId="{164 + index}" formatCode="{code}"/>' for index, code in enumerate(codes)
    )
    cells = "".join(f'<xf numFmtId="{164 + index}"/>' for index, _ in enumerate(codes))
    return (
        f'<styleSheet xmlns="{MAIN}"><numFmts>{formats}</numFmts>'
        f'<cellStyleXfs><xf numFmtId="14"/></cellStyleXfs>'
        f'<cellXfs><xf numFmtId="0"/><xf numFmtId="14"/><xf numFmtId="22"/>{cells}</cellXfs></styleSheet>'
    )


def _pack(parts: dict[str, str | bytes]) -> bytes:
    buffer = BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, content in parts.items():
            archive.writestr(name, content)
    return buffer.getvalue()


def _book(body: str, **parts: str) -> bytes:
    content = {
        "_rels/.rels": ROOT_RELS,
        "xl/workbook.xml": parts.pop("workbook", _workbook()),
        "xl/_rels/workbook.xml.rels": _workbook_rels(),
        "xl/worksheets/sheet1.xml": _sheet(body),
    }
    if "styles" in parts:
        content["xl/styles.xml"] = parts["styles"]
    if "shared" in parts:
        content["xl/sharedStrings.xml"] = f'<sst xmlns="{MAIN}">{parts["shared"]}</sst>'
    return _pack(content)


def test_reads_back_what_the_writer_builds():
    rows: list[list[CellValue]] = [
        ["Ana & Luis <3", date(1988, 3, 14), 3005550134, True],
        ["=SUM(A1)", datetime(2026, 9, 29, 14, 12), 10.5, None],
    ]
    content = build_xlsx(sheets=[ExcelSheet(name="Datos", headers=("a", "b", "c", "d"), rows=rows)])

    assert read_xlsx(content, max_rows=10) == [["a", "b", "c", "d"], *rows]


def test_a_phone_kept_as_a_number_is_a_whole_number():
    body = (
        '<row r="1"><c r="A1"><v>3005550134</v></c><c r="B1"><v>3.005550134E9</v></c>'
        '<c r="C1"><v>3005550134.0</v></c><c r="D1"><v>0.5</v></c><c r="E1"><v>-7</v></c></row>'
    )

    row = read_xlsx(_book(body), max_rows=5)[0]

    assert row == [3005550134, 3005550134, 3005550134, 0.5, -7]
    assert [type(value) for value in row] == [int, int, int, float, int]


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        ("dd/mm/yyyy", date(1988, 3, 14)),
        ("d-mmm", date(1988, 3, 14)),
        ("mmmm", date(1988, 3, 14)),
        ("[$-F800]dddd, mmmm dd, yyyy", date(1988, 3, 14)),
        ("yyyy-mm-dd hh:mm", datetime(1988, 3, 14)),
        ("dd/mm/yyyy;@", date(1988, 3, 14)),
        ("General", 32216),
        ("#,##0", 32216),
        ("[Red]0", 32216),
        ("0&quot; dias&quot;", 32216),
        ("[h]:mm", 32216),
    ],
)
def test_the_format_of_the_cell_tells_a_date_from_a_number(code: str, expected: CellValue):
    body = '<row r="1"><c r="A1" s="3"><v>32216</v></c></row>'

    assert read_xlsx(_book(body, styles=_styles(code)), max_rows=5) == [[expected]]


def test_built_in_dates_and_iso_dates():
    body = (
        '<row r="1"><c r="A1" s="1"><v>32216</v></c><c r="B1" s="2"><v>32216.75</v></c>'
        '<c r="C1" t="d"><v>2026-12-16</v></c><c r="D1" t="d"><v>2026-12-16T10:30:00</v></c></row>'
    )

    assert read_xlsx(_book(body, styles=_styles()), max_rows=5) == [
        [date(1988, 3, 14), datetime(1988, 3, 14, 18), date(2026, 12, 16), datetime(2026, 12, 16, 10, 30)]
    ]


def test_dates_before_march_1900_and_out_of_range():
    body = (
        '<row r="1"><c r="A1" s="1"><v>1</v></c><c r="B1" s="1"><v>59</v></c><c r="C1" s="1"><v>61</v></c>'
        '<c r="D1" s="1"><v>60</v></c><c r="E1" s="1"><v>-5</v></c><c r="F1" s="1"><v>99999999</v></c></row>'
    )

    assert read_xlsx(_book(body, styles=_styles()), max_rows=5) == [
        [date(1900, 1, 1), date(1900, 2, 28), date(1900, 3, 1), 60, -5, 99999999]
    ]


def test_the_1904_date_system():
    body = '<row r="1"><c r="A1" s="1"><v>30754</v></c></row>'
    workbook = _workbook(properties='<workbookPr date1904="1"/>')

    assert read_xlsx(_book(body, styles=_styles(), workbook=workbook), max_rows=5) == [[date(1988, 3, 14)]]


def test_a_clock_time_reads_as_its_text():
    body = '<row r="1"><c r="A1" s="3"><v>0.4375</v></c></row>'

    assert read_xlsx(_book(body, styles=_styles("hh:mm")), max_rows=5) == [["10:30"]]


def test_shared_inline_and_rich_texts():
    shared = (
        "<si><t>Ana</t></si>"
        '<si><r><rPr><b/></rPr><t xml:space="preserve">Luis </t></r><r><t>Zapata</t></r>'
        "<rPh><t>no</t></rPh></si>"
        "<si><t>uno_x000A_dos_xD800__x0000_</t></si>"
    )
    body = (
        '<row r="1"><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c><c r="C1" t="s"><v>2</v></c>'
        '<c r="D1" t="inlineStr"><is><r><t>Sol</t></r><r><t>edad</t></r></is></c></row>'
    )

    assert read_xlsx(_book(body, shared=shared), max_rows=5) == [["Ana", "Luis Zapata", "uno\ndos", "Soledad"]]


def test_formulas_give_their_saved_result_and_errors_are_blank():
    body = (
        '<row r="1"><c r="A1"><f>1+1</f><v>2</v></c><c r="B1" t="str"><f>A1&amp;"x"</f><v>2x</v></c>'
        '<c r="C1" t="e"><f>1/0</f><v>#DIV/0!</v></c><c r="D1" t="b"><v>1</v></c><c r="E1"><f>NOW()</f></c>'
        '<c r="F1" t="str"><v>fin</v></c></row>'
    )

    assert read_xlsx(_book(body), max_rows=5) == [[2, "2x", None, True, None, "fin"]]


def test_skipped_rows_and_merged_cells_stay_in_their_position():
    body = (
        '<row r="2"><c r="B2" t="str"><v>titulo</v></c><c r="C2" s="1"/></row>'
        '<row r="5"><c r="A5"><v>1</v></c><c r="D5"><v>4</v></c></row>'
    )

    assert read_xlsx(_book(body), max_rows=5) == [
        [None] * 4,
        [None, "titulo", None, None],
        [None] * 4,
        [None] * 4,
        [1, None, None, 4],
    ]


def test_cells_without_reference_follow_each_other():
    body = "<row><c><v>1</v></c><c><v>2</v></c></row><row><c><v>3</v></c></row>"

    assert read_xlsx(_book(body), max_rows=5) == [[1, 2], [3, None]]


def test_the_first_visible_sheet_with_data():
    sheets = (
        '<sheet name="Oculta" sheetId="1" state="hidden" r:id="rId1"/>'
        '<sheet name="Vacia" sheetId="2" r:id="rId2"/><sheet name="Datos" sheetId="3" r:id="rId3"/>'
    )
    content = _pack(
        {
            "_rels/.rels": ROOT_RELS,
            "xl/workbook.xml": _workbook(sheets),
            "xl/_rels/workbook.xml.rels": _workbook_rels(3),
            "xl/worksheets/sheet1.xml": _sheet("<row><c><v>1</v></c></row>"),
            "xl/worksheets/sheet2.xml": _sheet('<row r="900"><c r="ZZ900" s="4"/></row>'),
            "xl/worksheets/sheet3.xml": _sheet("<row><c><v>3</v></c></row>"),
        }
    )

    assert read_xlsx(content, max_rows=5) == [[3]]


def test_a_workbook_without_data_is_an_empty_table():
    assert read_xlsx(_book('<row r="1"><c r="A1"/></row>'), max_rows=5) == []


def test_the_strict_namespace_reads_the_same():
    strict_rels = "http://purl.oclc.org/ooxml/officeDocument/relationships"
    content = _pack(
        {
            "_rels/.rels": ROOT_RELS.replace(RELS, strict_rels),
            "xl/workbook.xml": _workbook().replace(RELS, strict_rels).replace(MAIN, STRICT),
            "xl/_rels/workbook.xml.rels": _workbook_rels().replace(RELS, strict_rels),
            "xl/worksheets/sheet1.xml": _sheet("<row><c><v>8</v></c></row>", STRICT),
        }
    )

    assert read_xlsx(content, max_rows=5) == [[8]]


def test_rows_and_columns_beyond_the_limit():
    far_row = '<row r="1048576"><c r="A1048576"><v>1</v></c></row>'
    far_column = '<row r="1"><c r="XFD1"><v>1</v></c></row>'

    with pytest.raises(TableTooLargeError):
        read_xlsx(_book(far_row), max_rows=10)
    with pytest.raises(TableTooLargeError):
        read_xlsx(_book(far_column), max_rows=10)
    assert read_xlsx(_book('<row r="1"><c r="BH1"><v>1</v></c></row>'), max_rows=1)[0][59] == 1


@pytest.mark.parametrize("limits", [{"max_rows": 0}, {"max_rows": 1, "max_columns": 0}])
def test_the_limits_are_at_least_one(limits: dict[str, int]):
    with pytest.raises(ValueError):
        read_xlsx(_book(""), **limits)


def test_a_giant_cell_is_refused():
    inline = f'<row><c t="inlineStr"><is><t>{"a" * 40_000}</t></is></c></row>'
    shared = f'<si><t>{"a" * 40_000}</t></si>'

    with pytest.raises(TableTooLargeError):
        read_xlsx(_book(inline), max_rows=5)
    with pytest.raises(TableTooLargeError):
        read_xlsx(_book('<row><c t="s"><v>0</v></c></row>', shared=shared), max_rows=5)


def test_a_zip_bomb_stops_at_the_allowed_bytes():
    bomb = _book("<row>" + " " * (80 * 1024 * 1024) + "</row>")
    started = time.perf_counter()

    assert len(bomb) < 200_000
    with pytest.raises(TableTooLargeError):
        read_xlsx(bomb, max_rows=5)
    with pytest.raises(TableTooLargeError):
        read_xlsx(bomb, max_rows=5, max_uncompressed_bytes=1_000_000)
    assert time.perf_counter() - started < 10


def test_a_zip_that_lies_about_its_size_is_refused():
    content = bytearray(_book("<row><c><v>1</v></c></row>" + " " * 1_000_000))
    with zipfile.ZipFile(BytesIO(bytes(content))) as archive:
        size = archive.getinfo("xl/worksheets/sheet1.xml").file_size
    lied = bytes(content).replace(size.to_bytes(4, "little"), (100).to_bytes(4, "little"))

    with pytest.raises(TableReadError):
        read_xlsx(lied, max_rows=5)


def test_a_zip_with_too_many_parts_is_refused():
    content = _pack({f"xl/p{number}": "" for number in range(10_001)})

    with pytest.raises(TableTooLargeError):
        read_xlsx(content, max_rows=5)


@pytest.mark.parametrize(
    "doctype",
    [
        '<!DOCTYPE x [<!ENTITY a "aaaaaaaaaa"><!ENTITY b "&a;&a;&a;">]>',
        '<!DOCTYPE x [<!ENTITY a SYSTEM "file:///C:/Windows/win.ini">]>',
        '<!DOCTYPE x SYSTEM "http://127.0.0.1:9/x.dtd">',
    ],
)
@pytest.mark.parametrize("part", ["xl/workbook.xml", "xl/worksheets/sheet1.xml"])
def test_xml_definitions_are_refused(doctype: str, part: str):
    parts = {
        "_rels/.rels": ROOT_RELS,
        "xl/workbook.xml": _workbook(),
        "xl/_rels/workbook.xml.rels": _workbook_rels(),
        "xl/worksheets/sheet1.xml": _sheet("<row><c><v>1</v></c></row>"),
    }
    parts[part] = doctype + parts[part]

    with pytest.raises(TableReadError):
        read_xlsx(_pack(parts), max_rows=5)


@pytest.mark.parametrize("target", ["../../../../etc/passwd", "file:///C:/Windows/win.ini", "", ".."])
def test_a_target_outside_the_workbook_is_refused(target: str):
    content = _pack(
        {
            "_rels/.rels": ROOT_RELS,
            "xl/workbook.xml": _workbook(),
            "xl/_rels/workbook.xml.rels": _workbook_rels().replace("worksheets/sheet1.xml", target),
        }
    )

    with pytest.raises(TableReadError):
        read_xlsx(content, max_rows=5)


def test_a_part_with_a_strange_name_is_harmless():
    content = _pack(
        {
            "../../evil.txt": "x",
            "C:\\evil.txt": "x",
            "_rels/.rels": ROOT_RELS,
            "xl/workbook.xml": _workbook(),
            "xl/_rels/workbook.xml.rels": _workbook_rels(),
            "xl/worksheets/sheet1.xml": _sheet("<row><c><v>1</v></c></row>"),
        }
    )

    assert read_xlsx(content, max_rows=5) == [[1]]


@pytest.mark.parametrize(
    "content",
    [
        b"",
        b"PK\x03\x04",
        b"hola",
        b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + bytes(600),
        _pack({"otro.txt": "x"}),
        _book('<row r="1"><c r="A1"><v>1</v></c>'),
        _book('<row r="1"><c r="A0"><v>1</v></c></row>'),
        _book('<row r="x"><c><v>1</v></c></row>'),
        _book('<row><c r="1A"><v>1</v></c></row>'),
        _book('<row><c t="s"><v>0</v></c></row>'),
        _book('<row><c t="s"><v>7</v></c></row>', shared="<si><t>a</t></si>"),
        _book('<row><c t="s"><v>-1</v></c></row>', shared="<si><t>a</t></si>"),
    ],
)
def test_a_damaged_or_protected_workbook_is_refused(content: bytes):
    with pytest.raises(TableReadError):
        read_xlsx(content, max_rows=5)


def test_a_truncated_workbook_is_refused_at_any_point():
    content = build_xlsx(sheets=[ExcelSheet(name="D", headers=("a",), rows=[["x" * 50]] * 50)])

    for cut in range(0, len(content) - 1, 97):
        with pytest.raises(TableReadError):
            read_xlsx(content[:cut], max_rows=100)


def test_a_flipped_byte_never_escapes_as_another_error():
    content = build_xlsx(sheets=[ExcelSheet(name="D", headers=("a",), rows=[["x" * 50]] * 5)])

    for position in range(0, len(content), 3):
        damaged = bytearray(content)
        damaged[position] ^= 0xFF
        try:
            read_xlsx(bytes(damaged), max_rows=100)
        except TableReadError:
            continue


def test_numbers_that_are_not_numbers_stay_as_text():
    body = "<row><c><v>1e999</v></c><c><v>abc</v></c><c><v>" + "9" * 5000 + "</v></c></row>"

    assert read_xlsx(_book(body), max_rows=5) == [["1e999", "abc", "9" * 5000]]
