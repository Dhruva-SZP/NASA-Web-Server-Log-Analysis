"""Unit tests for Common Log Format parser and diagnostics."""

from backend.parser import (
    build_raw_check_pattern,
    classify_url_category,
    inspect_line,
    parse_line_basic,
    parse_line_rich,
)


def test_parse_valid_line():
    line = '199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245'
    assert parse_line_basic(line) == ("199.72.81.55", "/history/apollo/", 200)
    rich = parse_line_rich(line)
    assert rich == ("199.72.81.55", "GET", "/history/apollo/", 200, 6245, "1995-07-01", "00")


def test_parse_dash_bytes_and_malformed():
    line_dash = 'burger.letters.com - - [01/Jul/1995:00:00:11 -0400] "GET /ksc.html HTTP/1.0" 304 -'
    rich = parse_line_rich(line_dash)
    assert rich is not None and rich[4] == 0 and rich[3] == 304

    assert parse_line_basic("alyssa.p") is None
    assert parse_line_basic('jumbo.jet.uk - - [11/Jul/1995:08:06:29 -0400] "GET  HTTP/1.0" 302 -') is None


def test_inspect_line_diagnostics():
    bad = inspect_line('jumbo.jet.uk - - [11/Jul/1995:08:06:29 -0400] "GET  HTTP/1.0" 302 -')
    assert bad["valid"] is False
    assert "Malformed" in bad["reason"]

    stray_quote = inspect_line(
        'jhanley.doe.state.la.us - - [08/Aug/1995:11:24:31 -0400] "GET /ksc.html" HTTP/1.0" 404 -'
    )
    assert stray_quote["valid"] is True
    assert stray_quote["fields"]["url"] == '/ksc.html"'
    assert stray_quote["warning"] is not None


def test_raw_check_pattern_avoids_stray_quote_false_match():
    pat = build_raw_check_pattern("/ksc.html")
    clean_line = '199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /ksc.html HTTP/1.0" 200 7000'
    stray_line = 'jhanley.doe.state.la.us - - [08/Aug/1995:11:24:31 -0400] "GET /ksc.html" HTTP/1.0" 404 -'
    assert pat.search(clean_line) is not None
    assert pat.search(stray_line) is None


def test_classify_url_category():
    assert classify_url_category("/images/NASA-logosmall.gif") == "Images & Media"
    assert classify_url_category("/ksc.html") == "HTML & Docs"
    assert classify_url_category("/shuttle/countdown/") == "Directory / Index"
    assert classify_url_category("/cgi-bin/imagemap/countdown") == "CGI / Scripts"
