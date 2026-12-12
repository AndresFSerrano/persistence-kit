from __future__ import annotations

import re
from xml.parsers import expat
from xml.sax.saxutils import escape, quoteattr

from persistence_kit.storage.errors import ContentRejectedError

SVG_CONTENT_TYPE = "image/svg+xml"
SVG_NAMESPACE = "http://www.w3.org/2000/svg"
XLINK_NAMESPACE = "http://www.w3.org/1999/xlink"
XML_NAMESPACE = "http://www.w3.org/XML/1998/namespace"
NAME_SEPARATOR = " "
SVG_ROOT = f"{SVG_NAMESPACE}{NAME_SEPARATOR}svg"
ROOT_NAMESPACES = f' xmlns="{SVG_NAMESPACE}" xmlns:xlink="{XLINK_NAMESPACE}"'
ATTRIBUTE_PREFIXES = {"": "", XLINK_NAMESPACE: "xlink:", XML_NAMESPACE: "xml:"}

NOT_AN_SVG = "El contenido del archivo no corresponde a su tipo (image/svg+xml)."
DEFINITIONS_REFUSED = "SVG con definiciones no admitidas; solo se admite SVG simple."

SVG_ELEMENTS = frozenset(
    {
        "svg",
        "g",
        "defs",
        "symbol",
        "use",
        "switch",
        "title",
        "desc",
        "path",
        "rect",
        "circle",
        "ellipse",
        "line",
        "polyline",
        "polygon",
        "text",
        "tspan",
        "textPath",
        "linearGradient",
        "radialGradient",
        "stop",
        "pattern",
        "clipPath",
        "mask",
        "marker",
        "image",
        "style",
        "filter",
        "feBlend",
        "feColorMatrix",
        "feComponentTransfer",
        "feComposite",
        "feConvolveMatrix",
        "feDiffuseLighting",
        "feDisplacementMap",
        "feDistantLight",
        "feDropShadow",
        "feFlood",
        "feFuncA",
        "feFuncB",
        "feFuncG",
        "feFuncR",
        "feGaussianBlur",
        "feMerge",
        "feMergeNode",
        "feMorphology",
        "feOffset",
        "fePointLight",
        "feSpecularLighting",
        "feSpotLight",
        "feTile",
        "feTurbulence",
        "animate",
        "animateMotion",
        "animateTransform",
        "set",
        "mpath",
    }
)

SVG_ATTRIBUTES = frozenset(
    {
        "id",
        "class",
        "style",
        "lang",
        "xml:lang",
        "xml:space",
        "version",
        "x",
        "y",
        "x1",
        "y1",
        "x2",
        "y2",
        "cx",
        "cy",
        "r",
        "rx",
        "ry",
        "fx",
        "fy",
        "fr",
        "width",
        "height",
        "d",
        "points",
        "pathLength",
        "transform",
        "transform-origin",
        "viewBox",
        "preserveAspectRatio",
        "offset",
        "gradientUnits",
        "gradientTransform",
        "spreadMethod",
        "patternUnits",
        "patternContentUnits",
        "patternTransform",
        "clipPathUnits",
        "maskUnits",
        "maskContentUnits",
        "markerUnits",
        "markerWidth",
        "markerHeight",
        "refX",
        "refY",
        "orient",
        "filterUnits",
        "primitiveUnits",
        "alignment-baseline",
        "baseline-shift",
        "clip",
        "clip-path",
        "clip-rule",
        "color",
        "color-interpolation",
        "color-interpolation-filters",
        "color-rendering",
        "direction",
        "display",
        "dominant-baseline",
        "enable-background",
        "fill",
        "fill-opacity",
        "fill-rule",
        "filter",
        "flood-color",
        "flood-opacity",
        "font-family",
        "font-size",
        "font-size-adjust",
        "font-stretch",
        "font-style",
        "font-variant",
        "font-weight",
        "image-rendering",
        "isolation",
        "letter-spacing",
        "lighting-color",
        "marker-start",
        "marker-mid",
        "marker-end",
        "mask",
        "mix-blend-mode",
        "opacity",
        "overflow",
        "paint-order",
        "shape-rendering",
        "stop-color",
        "stop-opacity",
        "stroke",
        "stroke-dasharray",
        "stroke-dashoffset",
        "stroke-linecap",
        "stroke-linejoin",
        "stroke-miterlimit",
        "stroke-opacity",
        "stroke-width",
        "text-anchor",
        "text-decoration",
        "text-rendering",
        "unicode-bidi",
        "vector-effect",
        "visibility",
        "word-spacing",
        "writing-mode",
        "dx",
        "dy",
        "rotate",
        "textLength",
        "lengthAdjust",
        "startOffset",
        "method",
        "spacing",
        "side",
        "type",
        "in",
        "in2",
        "result",
        "stdDeviation",
        "operator",
        "k1",
        "k2",
        "k3",
        "k4",
        "mode",
        "values",
        "tableValues",
        "slope",
        "intercept",
        "amplitude",
        "exponent",
        "scale",
        "xChannelSelector",
        "yChannelSelector",
        "baseFrequency",
        "numOctaves",
        "seed",
        "stitchTiles",
        "radius",
        "kernelMatrix",
        "kernelUnitLength",
        "order",
        "divisor",
        "bias",
        "targetX",
        "targetY",
        "edgeMode",
        "preserveAlpha",
        "surfaceScale",
        "diffuseConstant",
        "specularConstant",
        "specularExponent",
        "azimuth",
        "elevation",
        "z",
        "pointsAtX",
        "pointsAtY",
        "pointsAtZ",
        "limitingConeAngle",
        "attributeName",
        "attributeType",
        "begin",
        "dur",
        "end",
        "min",
        "max",
        "restart",
        "repeatCount",
        "repeatDur",
        "calcMode",
        "keyTimes",
        "keySplines",
        "keyPoints",
        "from",
        "to",
        "by",
        "additive",
        "accumulate",
        "path",
    }
)
REFERENCE_ATTRIBUTES = frozenset({"href", "xlink:href"})
NAMED_ANIMATIONS = frozenset({"animate", "animateTransform", "set"})
ANIMATED_ATTRIBUTES = SVG_ATTRIBUTES - {"style"}
EMBEDDING_ELEMENTS = frozenset({"image"})

LOCAL_REFERENCE = re.compile(r"#[\w.:-]+")
EMBEDDED_IMAGE = re.compile(r"data:image/(?:png|jpeg|gif|webp);base64,[A-Za-z0-9+/=\s]*", re.IGNORECASE)
UNSAFE_CSS = re.compile(r"<|\\|expression\s*\(|image-set\s*\(|-moz-binding|behavior\s*:", re.IGNORECASE)
CSS_COMMENT = re.compile(r"/\*.*?(?:\*/|\Z)", re.DOTALL)
CSS_IMPORT = re.compile(r"@import\b[^;]*;?", re.IGNORECASE)
CSS_URL_OPENING = re.compile(r"url\(", re.IGNORECASE)
CSS_SPACES = re.compile(r"\s*")
CSS_QUOTES = ("'", '"')
NO_URL = "none"


def sanitize_svg(data: bytes) -> bytes:
    return _SvgCleaner().clean(data)


def sanitize_css(css: str) -> str | None:
    if UNSAFE_CSS.search(css):
        return None
    cleaned = _with_local_urls_only(CSS_IMPORT.sub("", CSS_COMMENT.sub("", css)))
    if cleaned is None or CSS_IMPORT.search(cleaned) or UNSAFE_CSS.search(cleaned):
        return None
    return cleaned


def _with_local_urls_only(css: str) -> str | None:
    kept: list[str] = []
    done = 0
    for opening in CSS_URL_OPENING.finditer(css):
        if opening.start() < done:
            continue
        closing = _url_closing(css, opening.end())
        if closing < 0:
            return None
        kept.append(css[done : opening.start()])
        kept.append(_local_url(css[opening.end() : closing]))
        done = closing + 1
    kept.append(css[done:])
    return "".join(kept)


def _url_closing(css: str, start: int) -> int:
    content = CSS_SPACES.match(css, start).end()
    if not css.startswith(CSS_QUOTES, content):
        return css.find(")", content)
    end_of_quotes = css.find(css[content], content + 1)
    if end_of_quotes < 0:
        return -1
    return css.find(")", end_of_quotes)


def _local_url(content: str) -> str:
    reference = content.strip()
    if reference.startswith(CSS_QUOTES) and reference.endswith(reference[0]):
        reference = reference[1:-1]
    if LOCAL_REFERENCE.fullmatch(reference):
        return f"url({reference})"
    return NO_URL


def _svg_name(name: str) -> str | None:
    namespace, _, local = name.rpartition(NAME_SEPARATOR)
    return local if namespace == SVG_NAMESPACE else None


def _attribute_name(name: str) -> str | None:
    namespace, _, local = name.rpartition(NAME_SEPARATOR)
    prefix = ATTRIBUTE_PREFIXES.get(namespace)
    return None if prefix is None else f"{prefix}{local}"


def _safe_reference(element: str, value: str) -> str | None:
    reference = value.strip()
    if LOCAL_REFERENCE.fullmatch(reference):
        return reference
    if element in EMBEDDING_ELEMENTS and EMBEDDED_IMAGE.fullmatch(reference):
        return reference
    return None


def _attribute_value(element: str, name: str | None, value: str) -> str | None:
    if name in REFERENCE_ATTRIBUTES:
        return _safe_reference(element, value)
    if name not in SVG_ATTRIBUTES:
        return None
    return sanitize_css(value)


def _kept_attributes(element: str, attributes: dict[str, str]) -> str:
    kept: list[str] = []
    for raw_name, value in attributes.items():
        name = _attribute_name(raw_name)
        cleaned = _attribute_value(element, name, value)
        if cleaned is not None:
            kept.append(f" {name}={quoteattr(cleaned)}")
    return "".join(kept)


def _is_allowed(element: str | None, attributes: dict[str, str]) -> bool:
    if element not in SVG_ELEMENTS:
        return False
    if element not in NAMED_ANIMATIONS:
        return True
    target = attributes.get("attributeName", "").strip().rpartition(":")[2]
    return target in ANIMATED_ATTRIBUTES


class _SvgCleaner:
    def __init__(self) -> None:
        self._parts: list[str] = []
        self._rooted = False
        self._skipped = 0
        self._open = False
        self._style: list[str] | None = None
        self._style_attributes = ""

    def clean(self, data: bytes) -> bytes:
        parser = expat.ParserCreate(namespace_separator=NAME_SEPARATOR)
        parser.SetParamEntityParsing(expat.XML_PARAM_ENTITY_PARSING_NEVER)
        parser.buffer_text = True
        parser.StartDoctypeDeclHandler = self._doctype
        parser.StartElementHandler = self._start
        parser.EndElementHandler = self._end
        parser.CharacterDataHandler = self._text
        try:
            parser.Parse(data, True)
        except expat.ExpatError as exc:
            raise ContentRejectedError(NOT_AN_SVG) from exc
        return "".join(self._parts).encode("utf-8")

    def _doctype(
        self,
        name: str,
        system_id: str | None,
        public_id: str | None,
        has_internal_subset: bool,
    ) -> None:
        if has_internal_subset:
            raise ContentRejectedError(DEFINITIONS_REFUSED)

    def _start(self, name: str, attributes: dict[str, str]) -> None:
        if not self._rooted:
            self._enter_root(name)
        if self._skipped or self._style is not None:
            self._skipped += 1
            return
        element = _svg_name(name)
        if not _is_allowed(element, attributes):
            self._skipped = 1
            return
        self._close_pending()
        kept = _kept_attributes(element, attributes)
        if element == "style":
            self._style = []
            self._style_attributes = kept
            return
        namespaces = ROOT_NAMESPACES if not self._parts else ""
        self._parts.append(f"<{element}{namespaces}{kept}")
        self._open = True

    def _enter_root(self, name: str) -> None:
        if name != SVG_ROOT:
            raise ContentRejectedError(NOT_AN_SVG)
        self._rooted = True

    def _end(self, name: str) -> None:
        if self._skipped:
            self._skipped -= 1
            return
        if self._style is not None:
            self._end_style(self._style)
            return
        if self._open:
            self._parts.append("/>")
            self._open = False
            return
        self._parts.append(f"</{_svg_name(name)}>")

    def _end_style(self, style: list[str]) -> None:
        css = sanitize_css("".join(style))
        if css is not None:
            self._parts.append(f"<style{self._style_attributes}>{escape(css)}</style>")
        self._style = None

    def _text(self, text: str) -> None:
        if self._skipped:
            return
        if self._style is not None:
            self._style.append(text)
            return
        self._close_pending()
        self._parts.append(escape(text))

    def _close_pending(self) -> None:
        if self._open:
            self._parts.append(">")
            self._open = False
