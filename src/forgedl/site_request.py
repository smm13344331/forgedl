"""What a browser hands over with a download: the site's cookies, the page the
link was on and the browser's user agent (#22).

They are the browser's, for that one download. The service holds them in
memory while it downloads and never writes them to its database or its log;
``repr()`` of a :class:`SiteRequest` names how many there are, never their
values, so a stray log line cannot print them either.

The cookies go into the download's own cookie jar, each scoped to its domain
and path as the browser keeps it, so a redirect to another host does not
carry them there.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from http.cookies import CookieError, Morsel

import aiohttp
from yarl import URL

logger = logging.getLogger(__name__)

# Bounds on what a hand-over may carry: a browser sends a few dozen cookies.
MAX_COOKIES = 300
MAX_COOKIE_TEXT = 8192
MAX_HEADER_TEXT = 4096

# What no header value may hold: a line break would start a header of its own.
_FORBIDDEN = ("\r", "\n", "\0")


def _text(data: Mapping, key: str, *, limit: int, required: bool = False) -> str:
    value = data.get(key)
    if value is None or value == "":
        if required:
            raise ValueError(f"site: a cookie needs a {key}")
        return ""
    if not isinstance(value, str):
        raise ValueError(f"site: {key} must be text")
    if len(value) > limit:
        raise ValueError(f"site: {key} is longer than {limit} characters")
    if any(c in value for c in _FORBIDDEN):
        raise ValueError(f"site: {key} holds a line break")
    return value


@dataclass(frozen=True, repr=False)
class SiteCookie:
    """One cookie as the browser keeps it.

    ``domain`` is the host for a host-only cookie, or the domain it covers
    (``.example.org``) for one that its subdomains get too.
    """

    name: str
    value: str
    domain: str
    path: str = "/"
    secure: bool = False
    host_only: bool = True

    def __repr__(self) -> str:
        return "SiteCookie(...)"

    @classmethod
    def from_params(cls, data: object) -> SiteCookie:
        if not isinstance(data, Mapping):
            raise ValueError("site: each cookie must be an object")
        domain = _text(data, "domain", limit=255, required=True)
        if " " in domain or "/" in domain:
            raise ValueError("site: a cookie's domain is not a host name")
        path = _text(data, "path", limit=MAX_COOKIE_TEXT) or "/"
        if not path.startswith("/"):
            path = "/"
        return cls(
            name=_text(data, "name", limit=MAX_COOKIE_TEXT, required=True),
            value=_text(data, "value", limit=MAX_COOKIE_TEXT),
            domain=domain,
            path=path,
            secure=bool(data.get("secure", False)),
            host_only=bool(data.get("host_only", True)),
        )

    def to_params(self) -> dict:
        return {
            "name": self.name,
            "value": self.value,
            "domain": self.domain,
            "path": self.path,
            "secure": self.secure,
            "host_only": self.host_only,
        }


@dataclass(frozen=True, repr=False)
class SiteRequest:
    """The site's cookies, the referring page and the user agent of one download."""

    cookies: tuple[SiteCookie, ...] = ()
    referer: str | None = None
    user_agent: str | None = None

    def __repr__(self) -> str:
        parts = [f"{len(self.cookies)} cookie(s)"]
        if self.referer:
            parts.append("a referer")
        if self.user_agent:
            parts.append("a user agent")
        return f"SiteRequest({', '.join(parts)})"

    def __bool__(self) -> bool:
        return bool(self.cookies or self.referer or self.user_agent)

    @classmethod
    def from_params(cls, data: object) -> SiteRequest | None:
        """Read a request's ``site``; None when it has none.

        :raises ValueError: when it is not one: the reply's message says why,
            and never quotes a value.
        """
        if data is None:
            return None
        if not isinstance(data, Mapping):
            raise ValueError("site must be an object")
        cookies = data.get("cookies") or []
        if not isinstance(cookies, list):
            raise ValueError("site: cookies must be a list")
        if len(cookies) > MAX_COOKIES:
            raise ValueError(f"site: more than {MAX_COOKIES} cookies")
        referer = _text(data, "referer", limit=MAX_HEADER_TEXT) or None
        if referer is not None and not referer.startswith(("http://", "https://")):
            raise ValueError("site: the referer must be an HTTP or HTTPS address")
        site = cls(
            cookies=tuple(SiteCookie.from_params(c) for c in cookies),
            referer=referer,
            user_agent=_text(data, "user_agent", limit=MAX_HEADER_TEXT) or None,
        )
        return site or None

    def to_params(self) -> dict:
        params: dict = {"cookies": [c.to_params() for c in self.cookies]}
        if self.referer:
            params["referer"] = self.referer
        if self.user_agent:
            params["user_agent"] = self.user_agent
        return params

    def headers(self) -> dict[str, str]:
        """The headers every request of the download sends."""
        headers = {}
        if self.referer:
            headers["Referer"] = self.referer
        if self.user_agent:
            headers["User-Agent"] = self.user_agent
        return headers

    def cookie_jar(self) -> aiohttp.CookieJar:
        """A cookie jar of these cookies, each for its own domain and path.

        Call it on the download's event loop. Values are sent as the browser
        keeps them (``quote_cookie=False``); hosts that are IP addresses are
        allowed, as the browser allows them. A cookie the HTTP library cannot
        send (a name it refuses) is left out and counted in a warning.
        """
        jar = aiohttp.CookieJar(unsafe=True, quote_cookie=False)
        left_out = 0
        for cookie in self.cookies:
            # The value is the morsel's coded value as it is: Python's cookies
            # would quote some ("abc,def" as "abc\054def"), and older aiohttp
            # sends the coded value.
            morsel: Morsel = Morsel()
            try:
                morsel.set(cookie.name, cookie.value, cookie.value)
            except CookieError:
                left_out += 1
                continue
            morsel["path"] = cookie.path
            if not cookie.host_only:
                morsel["domain"] = cookie.domain
            if cookie.secure:
                morsel["secure"] = True
            host = cookie.domain.lstrip(".")
            scheme = "https" if cookie.secure else "http"
            try:
                origin = URL.build(scheme=scheme, host=host, path="/")
            except ValueError:
                left_out += 1
                continue
            jar.update_cookies({cookie.name: morsel}, response_url=origin)
        if left_out:
            logger.warning(
                "Left out %d cookie(s) of a hand-over that HTTP cannot send", left_out
            )
        return jar
