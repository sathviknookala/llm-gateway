"""jsonio: strict parsing, and output bytes that must not change."""

import hashlib

import pytest

from llmgw import jsonio


@pytest.mark.parametrize("raw", [
    b"{not json",
    b"",
    b"\xff\xfe",
    b"\xef\xbb\xbf{}",
    b'{"a": NaN}',
    b'{"a": -Infinity}',
    b'{"a": 1e999}',
    b'"\\ud800"',
    b'{"\\uDC00": 1}',
    b"1" * 5000,
    b"[" * 600 + b"]" * 600,
    b'{"a":' * 600 + b"1" + b"}" * 600,
    b"[" * 200_000 + b"]" * 200_000,
])
def test_loads_refuses_what_it_could_not_write_back(raw):
    with pytest.raises(ValueError):
        jsonio.loads(raw)


def test_loads_accepts_wide_shallow_and_escaped_input():
    assert jsonio.loads(b"[" + b"[]," * 2000 + b"[]]") == [[]] * 2001
    assert jsonio.loads(b'"' + b"[{" * 1000 + b'"') == "[{" * 1000
    assert jsonio.loads(b'"\\ud83d\\ude00 \\\\ud800"') == "\U0001f600 \\ud800"
    assert jsonio.loads("[" * 500 + "]" * 500)


def test_dumps_bytes_are_stable():
    # The mock's seeded scenarios hash these bytes; the digest was computed with orjson.
    body = {
        "model": "mock-small",
        "messages": [{"role": "user", "content": 'h\u00e9llo "q" \\ \n\t\x01 \u2028 \U0001f600 /'}],
        "temperature": 0.7, "max_tokens": 40, "mock": {"type": "small", "n": None, "t": True},
    }
    assert hashlib.sha256(jsonio.dumps(body, sort_keys=True)).hexdigest() == (
        "436182cf11ed12b0c4c9d10e46376965a2018119fd61ed9dfda695e2b52ab32c"
    )


def test_dumps_refuses_nan():
    with pytest.raises(ValueError):
        jsonio.dumps({"a": float("nan")})
