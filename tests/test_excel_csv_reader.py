import pytest

from persistence_kit.excel import TableReadError, TableTooLargeError, read_csv

TEXT = "Nombre;Celular;Nota\nAndrés Ñáñez;3005550134;«sí»\n"
TABLE = [["Nombre", "Celular", "Nota"], ["Andrés Ñáñez", "3005550134", "«sí»"]]


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig", "utf-16", "cp1252"])
def test_reads_the_encodings_a_spreadsheet_saves(encoding: str):
    assert read_csv(TEXT.encode(encoding), max_rows=10) == TABLE


def test_reads_utf16_big_endian_with_its_mark():
    assert read_csv(b"\xfe\xff" + TEXT.encode("utf-16-be"), max_rows=10) == TABLE


@pytest.mark.parametrize("delimiter", [",", ";", "\t"])
def test_finds_the_delimiter(delimiter: str):
    content = TEXT.replace(";", delimiter).encode()

    assert read_csv(content, max_rows=10) == TABLE


def test_commas_inside_the_values_do_not_confuse_the_delimiter():
    content = "Nombre;Celular\nMejía, Andrés;300\nZapata, Luis;301\n".encode()

    assert read_csv(content, max_rows=10)[1] == ["Mejía, Andrés", "300"]


def test_the_delimiter_line_of_excel_is_not_a_row():
    assert read_csv(b"sep=;\r\na,b;c\r\n", max_rows=10) == [["a,b", "c"]]


def test_quotes_and_line_breaks_inside_a_cell():
    content = b'Nombre,Nota\r\n"Ana ""la mona""","uno\ndos, tres"\r\n'

    assert read_csv(content, max_rows=10) == [["Nombre", "Nota"], ['Ana "la mona"', "uno\ndos, tres"]]


def test_blank_lines_stay_in_their_position_and_rows_are_even():
    assert read_csv(b"a,b,c\n\n1\n,,\n\n", max_rows=3) == [["a", "b", "c"], ["", "", ""], ["1", "", ""]]


def test_a_single_column():
    assert read_csv(b"Celular\n3005550134\n", max_rows=10) == [["Celular"], ["3005550134"]]


@pytest.mark.parametrize("content", [b"", b"\n\n", b"\xef\xbb\xbf"])
def test_nothing_to_read(content: bytes):
    assert read_csv(content, max_rows=10) == []


@pytest.mark.parametrize(
    "content",
    [b"a\x00b", b"\x89PNG\r\n\x1a\n", b"\xff\xd8\xff\xe1\x10abc", b"\xff\xfe\x00\xd8", b"\x81,\x8d", b"\xff\xfea\x00b"],
)
def test_what_is_not_text_is_refused(content: bytes):
    with pytest.raises(TableReadError):
        read_csv(content, max_rows=10)


def test_the_limits():
    with pytest.raises(TableTooLargeError):
        read_csv(b"a\nb\nc\n", max_rows=2)
    with pytest.raises(TableTooLargeError):
        read_csv(b"a,b,c\n", max_rows=2, max_columns=2)
    with pytest.raises(TableTooLargeError):
        read_csv(b"a," + b"x" * 40_000, max_rows=2)
    with pytest.raises(TableTooLargeError):
        read_csv(b"a," + b"x" * 200_000, max_rows=2)
    with pytest.raises(TableTooLargeError):
        read_csv(b"," * 100 + b"a", max_rows=2)
    with pytest.raises(ValueError):
        read_csv(b"a", max_rows=0)
