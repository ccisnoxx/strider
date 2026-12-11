# -*- coding: utf-8 -*-
"""Offline baseline tests verifying preserved Strider 1.x/2.0 spider authoring APIs."""

from strider.core.base_parser import BaseParser
from strider.network.item import Item, UpdateItem
from strider.network.request import Request
from strider.network.response import Response


def test_baseline_request_api():
    req = Request(
        "https://example.com/list?b=2&a=1",
        priority=100,
        callback="parse_detail",
        headers={"X-Client": "strider"},
        params={"page": 1},
    )
    assert req.url == "https://example.com/list?b=2&a=1"
    assert req.priority == 100
    assert req.callback == "parse_detail"
    assert req.get_headers()["X-Client"] == "strider"
    assert req.get_params() == {"page": 1}
    assert isinstance(req.fingerprint, str) and len(req.fingerprint) == 32

    cloned = req.copy()
    assert cloned.url == req.url
    assert cloned.priority == req.priority
    assert cloned.callback == req.callback


def test_baseline_item_and_update_item_api():
    class ProductItem(Item):
        __table_name__ = "products"

        def __init__(self, **kwargs):
            self.id = kwargs.get("id")
            self.title = kwargs.get("title")

    item = ProductItem(id=1, title="widget")
    assert item.table_name == "products"
    assert item.to_dict == {"id": 1, "title": "widget"}
    assert isinstance(item.fingerprint, str) and len(item.fingerprint) == 32

    class ProductUpdateItem(UpdateItem):
        __table_name__ = "products"
        __update_key__ = ["title"]

        def __init__(self, **kwargs):
            self.id = kwargs.get("id")
            self.title = kwargs.get("title")

    upd = ProductUpdateItem(id=1, title="widget-v2")
    assert upd.table_name == "products"
    assert list(upd.update_key) == ["title"]
    assert upd.to_dict == {"id": 1, "title": "widget-v2"}


def test_baseline_response_selectors_and_parser_defaults():
    html = (
        '<html><body>'
        '<h1>Strider</h1>'
        '<a href="/item/1">One</a>'
        '<a href="/item/2">Two</a>'
        '</body></html>'
    )
    resp = Response.from_text(html, url="https://example.com/index.html")
    assert resp.xpath("//h1/text()").extract_first() == "Strider"
    assert resp.css("a::text").extract() == ["One", "Two"]
    assert resp.re_first(r"<h1>(.*?)</h1>") == "Strider"

    class DemoParser(BaseParser):
        pass

    parser = DemoParser()
    assert parser.name == "DemoParser"
    assert parser.validate(Request("https://example.com"), resp) is None
