"""Rich markup for text from outside the code.

The CLI and the interactive app put file names, URLs, statuses and error texts
into Rich markup through :func:`escape`, so each prints as written.
"""

from __future__ import annotations

from rich.markup import escape as _rich_escape


def escape(text: str) -> str:
    r"""Return ``text`` as Rich markup that prints as written.

    The value must end its markup or be followed by plain text, never by a tag:
    a style that runs to the value's end is left open (Rich closes it at the
    end of the text). A part Rich would read as a tag, as ``[hd]``, is escaped
    (#17). ``rich.markup.escape`` also doubles one trailing backslash, so that a
    tag after the value is not escaped by it; with no tag after it, Rich prints
    both, and a file ``back\`` printed as ``back\\`` (#44, #58). That added
    backslash is taken off again.
    """
    escaped = _rich_escape(text)
    if escaped.endswith("\\\\") and not text.endswith("\\\\"):
        escaped = escaped[:-1]
    return escaped
