"""Check the rendered documentation, including links emitted by the search index."""
import argparse
import json
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit


class Page(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links = []
        self.anchors = set()
        self.search_actions = []
        self.search_action = None

    def handle_starttag(self, tag, attributes):
        attrs = dict(attributes)
        if tag == "form":
            method = (attrs.get("method") or "get").lower()
            if attrs.get("role") == "search" and method == "get":
                self.search_action = attrs.get("action")
        if (
            tag == "input"
            and attrs.get("type") == "search"
            and attrs.get("name") == "q"
            and self.search_action
        ):
            self.search_actions.append(self.search_action)
        for key in ("id", "name"):
            if attrs.get(key):
                self.anchors.add(attrs[key])
        key = {"a": "href", "img": "src", "script": "src", "link": "href", "form": "action"}.get(tag)
        if key and attrs.get(key):
            self.links.append(attrs[key])

    def handle_endtag(self, tag):
        if tag == "form":
            self.search_action = None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("site", type=Path)
    parser.add_argument("--base-path", default="/RDFAnalyzerCore")
    args = parser.parse_args()
    root = args.site.resolve()
    pages = {}
    for path in root.rglob("*.html"):
        if path.relative_to(root).parts[0] == "doxygen":
            continue
        page = Page()
        page.feed(path.read_text())
        pages[path] = page

    errors = []
    base = args.base_path.rstrip("/")
    home = pages.get(root / "index.html")
    if home is None or home.search_actions != [base + "/SEARCH.html"]:
        errors.append("index.html: expected one search form submitting q to SEARCH.html")
    urls = [entry["url"] for entry in json.loads((root / "search.json").read_text())]
    if len(urls) != len(set(urls)):
        errors.append("Duplicate URL in search.json")
    pages[root / "SEARCH.html"].links.extend(urls)
    for path, page in pages.items():
        for link in page.links:
            url = urlsplit(link)
            if url.scheme or url.netloc:
                continue
            name = unquote(url.path)
            if name.startswith("/"):
                if name != base and not name.startswith(base + "/"):
                    errors.append(f"{path.relative_to(root)}: outside project site: {link}")
                    continue
                target = root / name[len(base):].lstrip("/")
            else:
                target = path.parent / name if name else path
            target = target.resolve()
            if target.is_dir():
                target = target / "index.html"
            if not target.is_relative_to(root) or not target.is_file():
                errors.append(f"{path.relative_to(root)}: missing target: {link}")
            elif url.fragment and target in pages and unquote(url.fragment) not in pages[target].anchors:
                errors.append(f"{path.relative_to(root)}: missing anchor: {link}")
    if errors:
        raise SystemExit("\n".join(errors))
    print(f"Checked {len(pages)} rendered pages and {len(urls)} search entries.")


if __name__ == "__main__":
    main()
