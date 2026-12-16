"""Check stored attempt and submission identifiers."""

import re


def valid_identifier(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{32}", value) is not None
