import time
from pathlib import Path

import pytest

from persistence_kit.api.exceptions import ValidationException
from persistence_kit.storage import BytesUpload, ContentRejectedError, LocalObjectStorage, MediaStorage
from persistence_kit.storage import content_types
from persistence_kit.storage.content_types import ContentCheck, check_content, sanitize_content
from persistence_kit.storage.svg import DEFINITIONS_REFUSED, NOT_AN_SVG, sanitize_css, sanitize_svg

SVG = "http://www.w3.org/2000/svg"
XLINK = "http://www.w3.org/1999/xlink"
ROOT = f'<svg xmlns="{SVG}" xmlns:xlink="{XLINK}">'
EMPTY = f'<svg xmlns="{SVG}" xmlns:xlink="{XLINK}"/>'.encode()
PIXEL = (
    "data:image/png;base64,"
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)
PNG = b"\x89PNG\r\n\x1a\n" + bytes(24)


def svg(body: str) -> bytes:
    return f"{ROOT}{body}</svg>".encode()


ILLUSTRATOR_ROOT = (
    'version="1.1" id="Capa_1" x="0px" y="0px" viewBox="0 0 240 80" '
    'style="enable-background:new 0 0 240 80;" xml:space="preserve"'
)
ILLUSTRATOR_DRAWING = (
    "\n"
    '<style type="text/css">\n\t.st0{fill:url(#SVGID_1_);}\n\t.st1{clip-path:url(#SVGID_2_);}\n</style>\n'
    "<defs>\n"
    '\t<path id="a" d="M10 10h40v40H10z"/>\n'
    '\t<clipPath id="SVGID_2_"><use xlink:href="#a" style="overflow:visible;"/></clipPath>\n'
    "</defs>\n"
    '<linearGradient id="SVGID_1_" gradientUnits="userSpaceOnUse" x1="0" y1="40" x2="240" y2="40">\n'
    '\t<stop offset="0" style="stop-color:#C2410C"/>\n'
    '\t<stop offset="1" style="stop-color:#1E3A8A"/>\n'
    "</linearGradient>\n"
    '<radialGradient id="glow" cx="0.5" cy="0.5" r="0.5"><stop offset="0" stop-color="#ffffff" stop-opacity="0.8"/>'
    '<stop offset="1" stop-color="#ffffff" stop-opacity="0"/></radialGradient>\n'
    '<g class="st1"><rect x="10" y="10" class="st0" width="40" height="40"/></g>\n'
    '<use href="#a" x="60" fill="url(#glow)"/>\n'
    f'<image width="1" height="1" transform="matrix(16 0 0 16 120 30)" xlink:href="{PIXEL}"/>\n'
    '<text transform="matrix(1 0 0 1 150 50)" font-family="\'Montserrat-Bold\'" font-size="24px">'
    "Bella &amp; Co</text>\n"
    "</svg>"
)
ILLUSTRATOR_LOGO = (
    '<?xml version="1.0" encoding="utf-8"?>\n'
    "<!-- Generator: Adobe Illustrator 28.0.0, SVG Export Plug-In . SVG Version: 6.00 Build 0)  -->\n"
    '<!DOCTYPE svg PUBLIC "-//W3C//DTD SVG 1.1//EN" "http://www.w3.org/Graphics/SVG/1.1/DTD/svg11.dtd">\n'
    '<?xml-stylesheet href="https://evil.test/s.css" type="text/css"?>\n'
    f'<svg version="1.1" id="Capa_1" xmlns="{SVG}" xmlns:xlink="{XLINK}" x="0px" y="0px" viewBox="0 0 240 80" '
    f'style="enable-background:new 0 0 240 80;" xml:space="preserve">{ILLUSTRATOR_DRAWING}\n'
).encode()

INKSCAPE_LOGO = (
    '<?xml version="1.0" encoding="UTF-8" standalone="no"?>\n'
    '<svg width="64" height="64" viewBox="0 0 64 64" version="1.1" id="svg1" inkscape:version="1.3" '
    'sodipodi:docname="logo.svg" xmlns:inkscape="http://www.inkscape.org/namespaces/inkscape" '
    'xmlns:sodipodi="http://sodipodi.sourceforge.net/DTD/sodipodi-0.dtd" '
    f'xmlns="{SVG}" xmlns:svg="{SVG}" xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" '
    'xmlns:dc="http://purl.org/dc/elements/1.1/">'
    '<sodipodi:namedview id="namedview1" pagecolor="#ffffff"/>'
    "<metadata><rdf:RDF><dc:title>Logo</dc:title></rdf:RDF></metadata>"
    '<g inkscape:label="Capa 1" inkscape:groupmode="layer" id="layer1">'
    '<svg:circle style="fill:#c2410c;stroke:none" cx="32" cy="32" r="30"/></g></svg>'
).encode()

ATTACKS = [
    pytest.param(
        '<script>alert(1)</script><script xlink:href="https://evil.test/x.js"/><rect width="1"/>',
        '<rect width="1"/>',
        id="script",
    ),
    pytest.param(
        '<html:script xmlns:html="http://www.w3.org/1999/xhtml">alert(1)</html:script><rect width="1"/>',
        '<rect width="1"/>',
        id="script-from-another-namespace",
    ),
    pytest.param(
        '<g onload="alert(1)" onclick="alert(2)" onmouseover="alert(3)"><rect width="1" onfocusin="alert(4)"/></g>',
        '<g><rect width="1"/></g>',
        id="onload-and-every-on-attribute",
    ),
    pytest.param(
        '<rect xmlns:ev="http://www.w3.org/2001/xml-events" ev:event="click" width="1"/>',
        '<rect width="1"/>',
        id="xml-events",
    ),
    pytest.param(
        '<a href="javascript:alert(1)"><rect width="1"/></a><use href="javascript:alert(1)"/>'
        '<use xlink:href=" JaVaScRiPt:alert(1)"/><rect width="1"/>',
        '<use/><use/><rect width="1"/>',
        id="javascript-href",
    ),
    pytest.param(
        '<use href="https://evil.test/sprite.svg#icon"/><image href="https://evil.test/track.png" width="1"/>'
        '<linearGradient id="g" xlink:href="//evil.test/g.svg#g"/><g xml:base="https://evil.test/"><use href="#a"/></g>',
        '<use/><image width="1"/><linearGradient id="g"/><g><use href="#a"/></g>',
        id="external-href",
    ),
    pytest.param(
        '<image href="data:image/svg+xml;base64,PHN2Zz4=" width="1"/><use href="data:image/png;base64,iVBORw0KGgo="/>'
        '<image xlink:href="data:text/html,&lt;script&gt;alert(1)&lt;/script&gt;" width="2"/>',
        '<image width="1"/><use/><image width="2"/>',
        id="data-uri-that-is-not-a-raster-image",
    ),
    pytest.param(
        '<foreignObject width="100" height="100"><body xmlns="http://www.w3.org/1999/xhtml">'
        '<iframe src="javascript:alert(1)"></iframe><img src="x" onerror="alert(1)"/></body></foreignObject>'
        '<rect width="1"/>',
        '<rect width="1"/>',
        id="foreign-object-with-html",
    ),
    pytest.param(
        '<iframe src="https://evil.test"/><embed src="x.swf"/><object data="x"/><rect width="1"/>',
        '<rect width="1"/>',
        id="iframe-embed-object",
    ),
    pytest.param(
        '<use href="#a"><set attributeName="href" to="javascript:alert(1)"/></use>'
        '<animate xlink:href="#u" attributeName="xlink:href" values="javascript:alert(1)"/>'
        '<set attributeName=" href " to="https://evil.test"/><set attributeName="HREF" to="javascript:alert(1)"/>'
        '<animate attributeName="style" to="fill:red"/><animateTransform/>'
        '<animate attributeName="opacity" values="0;1" dur="2s"/><rect width="1"/>',
        '<use href="#a"/><animate attributeName="opacity" values="0;1" dur="2s"/><rect width="1"/>',
        id="animation-that-sets-href",
    ),
    pytest.param(
        '<style>@import url("https://evil.test/a.css");@import \'https://evil.test/b.css\';.a{fill:#c2410c}</style>'
        '<rect class="a" width="1"/>',
        '<style>.a{fill:#c2410c}</style><rect class="a" width="1"/>',
        id="css-import",
    ),
    pytest.param(
        "<style>.a{fill:url(https://evil.test/p.svg#p)}.b{background:URL( 'javascript:alert(1)' )}"
        ".c{fill:url(#g)}.d{fill:u/**/rl(https://evil.test/e)}</style>"
        '<rect style="fill:url(&quot;https://evil.test/x&quot;);stroke:url( #g )" fill="url(https://evil.test/y)"'
        ' width="1"/>',
        "<style>.a{fill:none}.b{background:none}.c{fill:url(#g)}.d{fill:none}</style>"
        '<rect style="fill:none;stroke:url(#g)" fill="none" width="1"/>',
        id="css-url-outside",
    ),
    pytest.param(
        "<style>.a{fill:u\\72l(https://evil.test)}</style>"
        "<style>@imp@import x;ort url(https://evil.test/c.css);</style>"
        "<style>.b{fill:url(https://evil.test/unclosed</style>"
        '<rect width="1" style="behavior:url(x.htc)" fill="expression(alert(1))" stroke="image-set(\'x.png\' 1x)"/>',
        '<rect width="1"/>',
        id="css-that-hides-what-it-loads",
    ),
]

DEFINITIONS = [
    pytest.param(
        f'<!DOCTYPE svg [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><svg xmlns="{SVG}"><text>&xxe;</text></svg>',
        id="xxe",
    ),
    pytest.param(
        '<?xml version="1.0"?><!DOCTYPE svg [<!ENTITY lol "lol">'
        '<!ENTITY lol1 "&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;">'
        '<!ENTITY lol2 "&lol1;&lol1;&lol1;&lol1;&lol1;&lol1;&lol1;&lol1;&lol1;&lol1;">'
        '<!ENTITY lol3 "&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;">'
        '<!ENTITY lol4 "&lol3;&lol3;&lol3;&lol3;&lol3;&lol3;&lol3;&lol3;&lol3;&lol3;">'
        '<!ENTITY lol5 "&lol4;&lol4;&lol4;&lol4;&lol4;&lol4;&lol4;&lol4;&lol4;&lol4;">'
        '<!ENTITY lol6 "&lol5;&lol5;&lol5;&lol5;&lol5;&lol5;&lol5;&lol5;&lol5;&lol5;">'
        '<!ENTITY lol7 "&lol6;&lol6;&lol6;&lol6;&lol6;&lol6;&lol6;&lol6;&lol6;&lol6;">'
        '<!ENTITY lol8 "&lol7;&lol7;&lol7;&lol7;&lol7;&lol7;&lol7;&lol7;&lol7;&lol7;">'
        '<!ENTITY lol9 "&lol8;&lol8;&lol8;&lol8;&lol8;&lol8;&lol8;&lol8;&lol8;&lol8;">'
        f']><svg xmlns="{SVG}"><text>&lol9;</text></svg>',
        id="billion-laughs",
    ),
    pytest.param(
        f'<!DOCTYPE svg [<!ENTITY % remote SYSTEM "https://evil.test/x.dtd"> %remote;]><svg xmlns="{SVG}"/>',
        id="parameter-entity",
    ),
    pytest.param(
        f'<!DOCTYPE svg [<!ATTLIST svg onload CDATA "alert(1)">]><svg xmlns="{SVG}"/>',
        id="attribute-defaults",
    ),
    pytest.param(
        '<!DOCTYPE svg PUBLIC "-//W3C//DTD SVG 1.1//EN" "http://www.w3.org/Graphics/SVG/1.1/DTD/svg11.dtd" ['
        '<!ENTITY ns_ai "http://ns.adobe.com/AdobeIllustrator/10.0/">]>'
        f'<svg xmlns="{SVG}" xmlns:i="&ns_ai;"/>',
        id="illustrator-with-editing-data",
    ),
]

NOT_SVG = [
    pytest.param(b"<html><body/></html>", id="html"),
    pytest.param(b"<svg><rect/></svg>", id="svg-without-namespace"),
    pytest.param(b'<svg xmlns="http://www.w3.org/1999/xhtml"/>', id="svg-in-another-namespace"),
    pytest.param(f'<svg xmlns="{SVG}"><rect></svg>'.encode(), id="broken"),
    pytest.param(f'<svg xmlns="{SVG}"/><svg xmlns="{SVG}"/>'.encode(), id="two-roots"),
    pytest.param(f'<svg xmlns="{SVG}"><text>&xxe;</text></svg>'.encode(), id="entity-never-declared"),
    pytest.param(f'<svg xmlns="{SVG}"><use xlink:href="#a"/></svg>'.encode(), id="prefix-never-declared"),
    pytest.param(b"", id="empty"),
    pytest.param(PNG, id="png"),
]


def _media(tmp_path: Path, *, verify_signature: bool = True) -> MediaStorage:
    return MediaStorage(
        storage=LocalObjectStorage(base_dir=str(tmp_path), public_base_url="", signing_secret="unused"),
        public_base_url="http://localhost:8000",
        url_prefix="/media/logos",
        allowed_content_types=("image/png", "image/svg+xml"),
        verify_signature=verify_signature,
    )


@pytest.mark.parametrize(("attack", "kept"), ATTACKS)
def test_attacks_come_out_clean_and_the_innocent_drawing_stays(attack: str, kept: str):
    assert sanitize_svg(svg(attack)) == svg(kept)


def test_the_root_loses_its_handlers_and_keeps_its_size():
    attack = f'<svg xmlns="{SVG}" onload="alert(1)" width="10" height="5"/>'.encode()

    assert sanitize_svg(attack) == f'<svg xmlns="{SVG}" xmlns:xlink="{XLINK}" width="10" height="5"/>'.encode()


@pytest.mark.parametrize("attack", DEFINITIONS)
def test_definitions_in_the_doctype_are_refused_before_anything_expands(attack: str):
    with pytest.raises(ContentRejectedError) as exc:
        sanitize_svg(attack.encode())

    assert str(exc.value) == DEFINITIONS_REFUSED


@pytest.mark.parametrize("data", NOT_SVG)
def test_content_that_is_not_an_svg_is_refused(data: bytes):
    with pytest.raises(ContentRejectedError) as exc:
        sanitize_svg(data)

    assert str(exc.value) == NOT_AN_SVG


def test_an_illustrator_export_keeps_its_gradients_clips_uses_and_embedded_png():
    expected = f'<svg xmlns="{SVG}" xmlns:xlink="{XLINK}" {ILLUSTRATOR_ROOT}>{ILLUSTRATOR_DRAWING}'

    assert sanitize_svg(ILLUSTRATOR_LOGO).decode() == expected


def test_an_inkscape_export_drops_its_editor_data_and_keeps_the_drawing():
    expected = (
        f'<svg xmlns="{SVG}" xmlns:xlink="{XLINK}" width="64" height="64" viewBox="0 0 64 64" version="1.1" id="svg1">'
        '<g id="layer1"><circle style="fill:#c2410c;stroke:none" cx="32" cy="32" r="30"/></g></svg>'
    )

    assert sanitize_svg(INKSCAPE_LOGO).decode() == expected


def test_a_prefixed_root_comes_out_in_the_default_namespace():
    prefixed = f'<s:svg xmlns:s="{SVG}"><s:rect width="1"/></s:svg>'.encode()

    assert sanitize_svg(prefixed) == svg('<rect width="1"/>')


def test_text_and_stylesheets_are_escaped_again():
    drawing = (
        "<title>Bella &amp; Co &lt;3</title><style><![CDATA[g>rect{fill:#c2410c}]]></style>"
        '<text x="1" font-family="&quot;Bella&quot; &amp; \'Co\'">a &gt; b</text>'
    )

    cleaned = sanitize_svg(svg(drawing))

    assert cleaned == svg(
        "<title>Bella &amp; Co &lt;3</title><style>g&gt;rect{fill:#c2410c}</style>"
        '<text x="1" font-family="&quot;Bella&quot; &amp; \'Co\'">a &gt; b</text>'
    )


def test_elements_inside_a_stylesheet_are_ignored():
    assert sanitize_svg(svg("<style>.a{fill:red}<g><rect/>texto</g>.b{fill:blue}</style>")) == svg(
        "<style>.a{fill:red}.b{fill:blue}</style>"
    )


def test_a_text_in_another_encoding_comes_out_in_utf8():
    latin = f'<?xml version="1.0" encoding="ISO-8859-1"?><svg xmlns="{SVG}"><title>Peluquería</title></svg>'

    assert sanitize_svg(latin.encode("latin-1")) == svg("<title>Peluquería</title>")


def test_a_deep_drawing_is_cleaned_without_recursion():
    depth = 20_000

    cleaned = sanitize_svg(svg("<g>" * depth + "</g>" * depth))

    assert cleaned.count(b"<g") == depth
    assert cleaned.endswith(b"<g/>" + b"</g>" * (depth - 1) + b"</svg>")


def test_an_empty_svg_stays_an_empty_svg():
    assert sanitize_svg(f'<svg xmlns="{SVG}"></svg>'.encode()) == EMPTY


@pytest.mark.parametrize(
    ("css", "cleaned"),
    [
        (".a{fill:url(#g)}", ".a{fill:url(#g)}"),
        (".a{fill:url('#g')}", ".a{fill:url(#g)}"),
        ('.a{fill:url(" #g")}', ".a{fill:none}"),
        (".a{fill:url(http://x.test/a.svg#g)}/* nota */", ".a{fill:none}"),
        ("@import 'x.css'", ""),
        (".a{fill:red", ".a{fill:red"),
        (".a{fill:u\\72l(x)}", None),
        (".a{fill:red}</style><script>alert(1)</script>", None),
        ("@imp@import x;ort 'y.css';", None),
        (".a{fill:url(#g", None),
        (".a{fill:red}/* sin cerrar url(http://x.test)", ".a{fill:red}"),
        ('.a{fill:url("a)b")}', ".a{fill:none}"),
        ('.a{fill:url("#g)}', None),
        ('.a{background:image-/**/set("http://x.test/a.png" 1x)}', None),
        ('.a{background:image-@import x;set("http://x.test/a.png" 1x)}', None),
        (".a{width:expr/**/ession(alert(1))}", None),
        (".a{beha/**/vior:none}", None),
    ],
)
def test_sanitize_css_keeps_only_local_urls(css: str, cleaned: str | None):
    assert sanitize_css(css) == cleaned


@pytest.mark.parametrize(
    "css",
    [
        "url(" + " " * 4_000,
        "url('a" + " " * 200_000 + "x",
        "url(" * 50_000,
        "url('" * 50_000,
        "/*" * 100_000,
        "@import" * 30_000,
        "expression " * 20_000,
    ],
    ids=["spaces", "quoted spaces", "urls", "quoted urls", "comments", "imports", "expressions"],
)
def test_sanitize_css_takes_the_same_time_per_character_whatever_the_css(css: str):
    start = time.perf_counter()
    sanitize_css(css)
    assert time.perf_counter() - start < 1


@pytest.mark.asyncio
async def test_verified_media_keeps_the_clean_svg(tmp_path: Path):
    media = _media(tmp_path)
    upload = svg('<script>alert(1)</script><rect width="1" onclick="alert(2)"/>')

    validated = await media.read_validated_upload(BytesUpload(upload, "Image/SVG+XML; charset=utf-8"))
    read = await media.read_upload(BytesUpload(upload, "image/svg+xml"))

    assert validated.data == read == svg('<rect width="1"/>')
    assert validated.content_type == "image/svg+xml"
    assert media.validate_upload(ILLUSTRATOR_LOGO, "image/svg+xml") == sanitize_svg(ILLUSTRATOR_LOGO)


@pytest.mark.asyncio
async def test_verified_media_refuses_definitions_with_their_reason(tmp_path: Path):
    media = _media(tmp_path)
    attack = f'<!DOCTYPE svg [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><svg xmlns="{SVG}"/>'.encode()

    with pytest.raises(ValidationException) as exc:
        await media.read_upload(BytesUpload(attack, "image/svg+xml"))

    assert exc.value.detail == DEFINITIONS_REFUSED
    assert [path for path in tmp_path.rglob("*") if path.is_file()] == []


@pytest.mark.parametrize("data", [param for param in NOT_SVG if param.id != "empty"])
def test_verified_media_refuses_what_is_not_an_svg(tmp_path: Path, data: bytes):
    with pytest.raises(ValidationException) as exc:
        _media(tmp_path).validate_upload(data, "image/svg+xml")

    assert exc.value.detail == "El contenido del archivo no corresponde a su tipo (image/svg+xml)."


def test_unverified_media_keeps_the_svg_as_it_came(tmp_path: Path):
    upload = svg("<script>alert(1)</script>")

    assert _media(tmp_path, verify_signature=False).validate_upload(upload, "image/svg+xml") is upload


def test_raster_uploads_come_back_untouched(tmp_path: Path):
    assert _media(tmp_path).validate_upload(PNG, "image/png") is PNG


def test_svg_keys_get_their_extension():
    assert MediaStorage.CONTENT_TYPE_TO_EXTENSION["image/svg+xml"] == "svg"


@pytest.mark.parametrize(
    ("data", "result"),
    [
        (svg('<rect width="1"/>'), ContentCheck.MATCHES),
        (ILLUSTRATOR_LOGO, ContentCheck.MATCHES),
        (b"<html><body/></html>", ContentCheck.MISMATCH),
        (f'<!DOCTYPE svg [<!ENTITY a "b">]><svg xmlns="{SVG}"/>'.encode(), ContentCheck.MISMATCH),
        ("<svg>ñ</svg>".encode("latin-1"), ContentCheck.MISMATCH),
    ],
)
def test_check_content_reads_an_svg_instead_of_trusting_any_text(data: bytes, result: ContentCheck):
    assert check_content(data, "image/svg+xml") is result


def test_types_without_a_sanitizer_are_left_alone():
    assert sanitize_content(PNG, "image/png") is PNG


def _shout(data: bytes) -> bytes:
    if not data.isascii():
        raise ContentRejectedError("Solo texto ASCII.")
    return data.upper()


def test_a_registered_sanitizer_cleans_and_checks_its_type(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setitem(content_types.CONTENT_SANITIZERS, "text/x-grito", _shout)
    media = MediaStorage(
        storage=LocalObjectStorage(base_dir=str(tmp_path), public_base_url="", signing_secret="unused"),
        public_base_url=None,
        url_prefix="/media/gritos",
        allowed_content_types=("text/x-grito",),
        verify_signature=True,
    )

    with pytest.raises(ValidationException) as exc:
        media.validate_upload("ñandú".encode(), "text/x-grito")

    assert media.validate_upload(b"hola", "text/x-grito") == b"HOLA"
    assert check_content("ñandú".encode(), "text/x-grito") is ContentCheck.MISMATCH
    assert exc.value.detail == "Solo texto ASCII."
