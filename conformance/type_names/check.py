"""Check native store API names against core's names (COMP-F20-C01).

Generate API docs with the workspace toolchain, for each feature profile:

    cargo doc --locked --no-deps -p raddle -p raddle-postgres -p raddle-sqlite
    python3 conformance/type_names/check.py target/doc

Pass `--all-features` to the same Cargo command for the all-features profile.
The input is rustdoc's public item index, not a scan of source declarations.
"""

import argparse
from collections import defaultdict
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote


# These names are already shipped and represent independently owned APIs.
# An exception covers one pair of paths, never every occurrence of a name.
TOLERATED = {
    ("raddle::conversation::Error", "raddle_postgres::Error"),  # Conversation vs database
    ("raddle::conversation::Error", "raddle_postgres::external_tables::Error"),  # Table listener
    ("raddle::conversation::Error", "raddle_sqlite::Error"),  # Conversation vs database
    ("raddle::retry::RetryPolicy", "raddle_postgres::RetryPolicy"),  # Inline vs durable retry
}
TYPE_PAGES = {"struct", "enum", "union", "trait", "traitalias", "type"}


class ItemIndex(HTMLParser):
    def __init__(self):
        super().__init__()
        self.in_items = False
        self.paths = set()

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "ul" and "all-items" in (attrs.get("class") or "").split():
            self.in_items = True
        if tag != "a" or not self.in_items or not attrs.get("href"):
            return
        *modules, page = unquote(attrs["href"]).split("/")
        kind, _, filename = page.partition(".")
        if kind in TYPE_PAGES and filename.endswith(".html"):
            self.paths.add("::".join([*modules, filename.removesuffix(".html")]))

    def handle_endtag(self, tag):
        if tag == "ul":
            self.in_items = False


def type_names(doc_root, crate):
    index = ItemIndex()
    index.feed((doc_root / crate / "all.html").read_text(encoding="utf-8"))
    index.close()
    if not index.paths:
        raise ValueError(f"{crate}: no public type pages found in the rustdoc index")
    names = defaultdict(set)
    for path in index.paths:
        names[path.split("::")[-1]].add(f"{crate}::{path}")
    return names


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("doc_root", type=Path)
    args = parser.parse_args()
    core = type_names(args.doc_root, "raddle")
    collisions = set()
    for crate in ("raddle_postgres", "raddle_sqlite"):
        provider = type_names(args.doc_root, crate)
        collisions.update(
            (core_path, provider_path)
            for name in core.keys() & provider.keys()
            for core_path in core[name]
            for provider_path in provider[name]
        )

    for core_path, provider_path in sorted(collisions - TOLERATED):
        print(f"Unintended type name collision: {core_path} and {provider_path}")
    for core_path, provider_path in sorted(TOLERATED - collisions):
        print(f"Remove obsolete exception: {core_path} and {provider_path}")
    if collisions != TOLERATED:
        return 1
    print("PostgreSQL and SQLite API names match the declared core collision exceptions.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
