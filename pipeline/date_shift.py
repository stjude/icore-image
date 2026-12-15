"""Shift dates in report text by the same number of days the DICOM engine uses."""

import re
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta
from dateutil import parser as date_parser

_STYLES = (
    "%m/%d/%Y",
    "%m-%d-%Y",
    "%Y-%m-%d",
    "%B %d, %Y",
    "%b %d, %Y",
    "%b. %d, %Y",
    "%B %d %Y",
    "%b %d %Y",
    "%b. %d %Y",
    "%d %B %Y",
    "%d %b %Y",
    "%d-%b-%Y",
)


def parse_date_shift_days(anonymizer_script: str | None) -> int | None:
    """The run-wide ``DATEINC`` offset from a CTP anonymizer script, if present."""
    if not anonymizer_script:
        return None
    try:
        root = ET.fromstring(anonymizer_script)
    except ET.ParseError:
        return None
    for param in root.iter("p"):
        if param.get("t") == "DATEINC":
            try:
                return int((param.text or "").strip())
            except ValueError:
                return None
    return None


def _complete_date(text: str) -> date | None:
    """The date in ``text`` if it names a day, month and four-digit year, else None."""
    if re.search(r"(?<!\d)\d{8}(?!\d)", text):
        return None  # DICOM-style digits could be an identifier
    if not re.search(r"(?<!\d)(?:19|20)\d{2}(?!\d)", text):
        return None  # two-digit years are ambiguous
    try:
        # Parse twice with different defaults: a part that differs was missing.
        first = date_parser.parse(text, default=datetime(2001, 1, 1))
        second = date_parser.parse(text, default=datetime(2002, 2, 2))
    except (ValueError, OverflowError):
        return None
    if first != second or first.time() != datetime.min.time():
        return None
    return first.date()


def _render(day: date, style: str, unpadded: bool) -> str:
    text = day.strftime(style)
    return re.sub(r"(?<!\d)0(\d)", r"\1", text) if unpadded else text


def shift_date(text: str, days: int) -> str | None:
    """``text`` as a date moved by ``days``, in its own style, or None if not shiftable."""
    original = _complete_date(text.strip())
    if original is None:
        return None
    try:
        moved = original + timedelta(days=days)
    except OverflowError:
        return None
    for style in _STYLES:
        for unpadded in (False, True) if "%m" in style else (True, False):
            if _render(original, style, unpadded).lower() == text.strip().lower():
                shifted = _render(moved, style, unpadded)
                return shifted.upper() if text.isupper() else shifted
    return moved.isoformat()
