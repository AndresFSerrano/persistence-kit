import codecs
import re

_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0e-\x1f]")
_UTF16_BOMS = (codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)


def _decoded(data: bytes, encoding: str) -> str | None:
    try:
        return data.decode(encoding)
    except UnicodeDecodeError:
        return None


def _without_controls(text: str | None) -> str | None:
    if text is None or _CONTROL_CHARS.search(text):
        return None
    return text


def decode_text(data: bytes) -> str | None:
    """Return the text of a file saved by a spreadsheet, or None when it is not text.

    Reads UTF-8 with or without BOM, UTF-16 with BOM and Windows-1252.
    """
    if data.startswith(_UTF16_BOMS):
        return _without_controls(_decoded(data, "utf-16"))
    if b"\x00" in data:
        return None
    text = _decoded(data, "utf-8-sig")
    return text if text is not None else _without_controls(_decoded(data, "cp1252"))
