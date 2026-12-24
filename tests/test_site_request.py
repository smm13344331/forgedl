"""What a browser hands over with a download (#22): reading it, its headers,
its cookie jar's scoping, and that its repr names no value."""

import pytest
from yarl import URL

from forgedl.site_request import MAX_COOKIES, SiteCookie, SiteRequest

SECRET = "s3cret-cookie-value"


def _cookie(**changes) -> dict:
    cookie = {
        "name": "session",
        "value": SECRET,
        "domain": "files.example.org",
        "path": "/",
        "secure": False,
        "host_only": True,
    }
    cookie.update(changes)
    return cookie


def test_no_site_is_none():
    assert SiteRequest.from_params(None) is None
    assert SiteRequest.from_params({}) is None
    assert SiteRequest.from_params({"cookies": []}) is None


def test_read_and_written_back():
    params = {
        "cookies": [_cookie()],
        "referer": "https://files.example.org/list.html",
        "user_agent": "Mozilla/5.0 (X11; Linux x86_64) Firefox/140.0",
    }
    site = SiteRequest.from_params(params)
    assert site is not None
    assert site.cookies == (SiteCookie("session", SECRET, "files.example.org"),)
    assert SiteRequest.from_params(site.to_params()) == site
    assert site.headers() == {
        "Referer": "https://files.example.org/list.html",
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) Firefox/140.0",
    }


@pytest.mark.parametrize(
    "params, words",
    [
        ("cookies", "must be an object"),
        ({"cookies": "a=b"}, "must be a list"),
        ({"cookies": [_cookie()] * (MAX_COOKIES + 1)}, "more than"),
        ({"cookies": [_cookie(name="")]}, "needs a name"),
        ({"cookies": [_cookie(domain="a b")]}, "not a host name"),
        ({"cookies": [_cookie(value="a\r\nX-Evil: 1")]}, "line break"),
        ({"referer": "javascript:alert(1)"}, "HTTP or HTTPS"),
        ({"referer": "https://a.example/\r\nX: 1"}, "line break"),
        ({"user_agent": 5}, "must be text"),
    ],
)
def test_refused_without_quoting_a_value(params, words):
    with pytest.raises(ValueError, match=words) as refused:
        SiteRequest.from_params(params)
    assert SECRET not in str(refused.value)


def test_repr_names_no_value():
    site = SiteRequest.from_params(
        {"cookies": [_cookie()], "referer": "https://a.example/p", "user_agent": "UA/1"}
    )
    text = f"{site!r} {site.cookies!r} {site}"
    assert SECRET not in text
    assert "a.example" not in text and "UA/1" not in text
    assert "1 cookie(s)" in text


async def test_each_cookie_goes_only_where_the_browser_sends_it():
    site = SiteRequest.from_params(
        {
            "cookies": [
                _cookie(name="host", domain="files.example.org"),
                _cookie(name="wide", domain=".example.org", host_only=False),
                _cookie(name="safe", domain="files.example.org", secure=True),
                _cookie(name="deep", domain="files.example.org", path="/private"),
                _cookie(name="ip", domain="127.0.0.1"),
            ]
        }
    )
    jar = site.cookie_jar()

    def names(url: str) -> set[str]:
        return set(jar.filter_cookies(URL(url)).keys())

    assert names("http://files.example.org/a.iso") == {"host", "wide"}
    assert names("https://files.example.org/private/a.iso") == {
        "host", "wide", "safe", "deep",
    }
    assert names("http://cdn.example.org/a.iso") == {"wide"}
    assert names("http://other.example.net/a.iso") == set()
    assert names("http://127.0.0.1:8080/a.iso") == {"ip"}


async def test_values_are_sent_as_the_browser_keeps_them():
    # Python's cookies would send this one quoted, as "abc\054def".
    raw = "abc,def"
    site = SiteRequest(cookies=(SiteCookie("token", raw, "127.0.0.1"),))
    jar = site.cookie_jar()
    sent = jar.filter_cookies(URL("http://127.0.0.1/x"))["token"]
    assert sent.coded_value == raw


async def test_a_request_sends_the_cookies_and_headers_as_given():
    from aiohttp import ClientTimeout, web

    from forgedl.downloader import http_session

    seen = {}

    async def echo(request):
        seen.update(request.headers)
        return web.Response(text="ok")

    app = web.Application()
    app.router.add_get("/x", echo)
    runner = web.AppRunner(app)
    await runner.setup()
    site_server = web.TCPSite(runner, "127.0.0.1", 0)
    await site_server.start()
    port = site_server._server.sockets[0].getsockname()[1]
    site = SiteRequest(
        cookies=(SiteCookie("token", "abc,def", "127.0.0.1"),
                 SiteCookie("session", SECRET, "127.0.0.1")),
        referer="http://127.0.0.1/page.html",
        user_agent="TestBrowser/1.0",
    )
    try:
        async with http_session(ClientTimeout(total=10), site) as session:
            async with session.get(f"http://127.0.0.1:{port}/x") as response:
                assert response.status == 200
    finally:
        await runner.cleanup()
    assert sorted(seen["Cookie"].split("; ")) == ["session=" + SECRET, "token=abc,def"]
    assert seen["Referer"] == "http://127.0.0.1/page.html"
    assert seen["User-Agent"] == "TestBrowser/1.0"
