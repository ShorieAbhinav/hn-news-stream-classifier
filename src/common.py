"""Shared parsing and label definitions. No locally hardcoded paths."""
from __future__ import annotations

from html import unescape
from html.parser import HTMLParser
import re

AG_NEWS_LABELS = {0: "World", 1: "Sports", 2: "Business", 3: "Sci/Tech"}
HUMAN_LABELS = set(AG_NEWS_LABELS.values()) | {"None of these"}


class _StripHTML(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.chunks: list[str] = []

    def handle_data(self, data: str) -> None:
        self.chunks.append(data)

    def handle_starttag(self, tag: str, attrs: list) -> None:
        if tag in {"p", "br", "li", "div"}:
            self.chunks.append(" ")

    def handle_endtag(self, tag: str) -> None:
        if tag in {"p", "li", "div"}:
            self.chunks.append(" ")


def clean_html(value: str | None) -> str:
    """Convert HN HTML snippets to readable text, not to markup."""
    parser = _StripHTML()
    parser.feed(value or "")
    return re.sub(r"\s+", " ", unescape(" ".join(parser.chunks))).strip()


def hn_item_to_message(item: dict | None) -> dict | None:
    """Extract text from public Hacker News stories/comments."""
    if not isinstance(item, dict) or item.get("deleted") or item.get("dead"):
        return None
    if item.get("type") not in {"comment", "story"} or "id" not in item:
        return None
    if item["type"] == "story":
        title = str(item.get("title") or "").strip()
        body = clean_html(item.get("text"))
        text = " ".join(part for part in (title, body) if part).strip()
    else:
        text = clean_html(item.get("text"))
    if len(text) < 15:
        return None
    return {
        "message_id": str(item["id"]),
        "text": text,
        "source": "Hacker News API",
        "item_type": str(item["type"]),
        "source_timestamp": int(item.get("time") or 0),
        "source_url": f"https://news.ycombinator.com/item?id={item['id']}",
    }


def entity_key(entity: str, entity_type: str) -> str:
    """Stable ID for Elasticsearch upsert; preserve original display casing."""
    return f"{entity_type.strip()}|{re.sub(r'\s+', ' ', entity.strip()).casefold()}"


def human_label(value: str) -> str:
    """Normalize labels for manual evaluation without guessing missing labels."""
    normalized = (value or "").strip()
    candidates = {x.casefold(): x for x in HUMAN_LABELS}
    if normalized.casefold() == "none":
        return "None of these"
    if normalized.casefold() not in candidates:
        raise ValueError(f"Invalid or missing human label: {value!r}. Use {sorted(HUMAN_LABELS)}")
    return candidates[normalized.casefold()]
