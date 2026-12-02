"""A plugin platform is a lazily created ``Platform`` pseudo-member.

Reading ``Platform.FEISHU`` on a host that never configured Feishu raises AttributeError, because
the member is only created by the first ``Platform("feishu")`` call. Gateway code that needs to know
"is this Feishu?" must compare the value, not the member - this guards the whole gateway package.
"""

from __future__ import annotations

import io
import tokenize
from pathlib import Path
from types import SimpleNamespace

from gateway.platforms.base import is_platform

GATEWAY = Path(__file__).resolve().parents[2] / "gateway"
PLUGIN_PLATFORMS = ("FEISHU", "WEIXIN", "QQBOT", "YUANBAO", "DINGTALK")


def _platform_attribute_reads(path: Path):
    """``Platform.NAME`` attribute reads in *path*, ignoring comments and string literals."""
    found = []
    with path.open("rb") as fh:
        tokens = [t for t in tokenize.tokenize(fh.readline)
                  if t.type not in (tokenize.COMMENT, tokenize.STRING, tokenize.NL, tokenize.NEWLINE)]
    for i, tok in enumerate(tokens[:-2]):
        if (tok.type == tokenize.NAME and tok.string == "Platform"
                and tokens[i + 1].type == tokenize.OP and tokens[i + 1].string == "."
                and tokens[i + 2].type == tokenize.NAME
                and tokens[i + 2].string in PLUGIN_PLATFORMS):
            found.append(f"{path.name}:{tok.start[0]}: Platform.{tokens[i + 2].string}")
    return found


def test_gateway_never_reads_a_plugin_platform_attribute():
    offenders = []
    for path in sorted(GATEWAY.rglob("*.py")):
        offenders += _platform_attribute_reads(path)
    assert not offenders, (
        "plugin platforms are pseudo-members created on first Platform(name); a host without that "
        "platform's config never builds them, so the attribute read raises AttributeError:\n"
        + "\n".join(offenders)
    )


def test_is_platform_normalizes_strings_members_and_none():
    assert is_platform(SimpleNamespace(value="feishu"), "feishu")
    assert is_platform("feishu", "FEISHU")
    assert not is_platform(SimpleNamespace(value="slack"), "feishu")
    assert not is_platform(None, "feishu")
