# -*- coding: utf-8 -*-
"""
Created on 2018-07-26 22:28:10
---------
@summary: 定义实体
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""

import hashlib
import json
import re
from reprlib import recursive_repr
from typing import Any, List, Optional, Tuple

import strider.utils.tools as tools
from strider.core.serialization import item_scalar_tag
from strider.utils.redact import redact_value


def _typed_canonical_value(value: Any) -> Any:
    """Tag Python types explicitly so 0, False, '', None, and missing never collide."""
    if value is None:
        return ["null", None]
    if isinstance(value, bool):
        return ["bool", value]
    if isinstance(value, int):
        return ["int", value]
    if isinstance(value, float):
        return ["float", value]
    if isinstance(value, str):
        return ["str", value]
    if isinstance(value, (list, tuple)):
        return ["list", [_typed_canonical_value(v) for v in value]]
    if isinstance(value, dict):
        return [
            "dict",
            [
                [str(k), _typed_canonical_value(v)]
                for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))
            ],
        ]
    scalar = item_scalar_tag(value)
    if scalar is not None:
        return scalar.split(":", 1)
    return [type(value).__name__, str(value)]


class ItemMetaclass(type):
    def __new__(cls, name, bases, attrs):
        attrs.setdefault("__name__", None)
        attrs.setdefault("__table_name__", None)
        attrs.setdefault("__name_underline__", None)
        attrs.setdefault("__update_key__", None)
        attrs.setdefault("__unique_key__", None)
        attrs.setdefault("__pipelines__", None)
        attrs.setdefault("__pipeline_routes__", None)

        return type.__new__(cls, name, bases, attrs)


class Item(metaclass=ItemMetaclass):
    __unique_key__: List = []
    __pipelines__: List = None
    __pipeline_routes__: Optional[Tuple[str, ...]] = None

    def __init__(self, **kwargs):
        self.__dict__ = kwargs

    @recursive_repr("<recursive Item>")
    def __repr__(self):
        return "<{}: {}>".format(
            self.item_name, tools.dumps_json(redact_value(self.to_dict))
        )

    def __getitem__(self, key):
        return self.__dict__[key]

    def __setitem__(self, key, value):
        self.__dict__[key] = value

    def update(self, *args, **kwargs):
        """
        更新字段，与字典使用方法一致
        """
        self.__dict__.update(*args, **kwargs)

    def update_strict(self, *args, **kwargs):
        """
        更新严格更新，只更新item中有的字段
        """
        for key, value in dict(*args, **kwargs).items():
            if key in self.__dict__:
                self.__dict__[key] = value

    def pre_to_db(self):
        """
        入库前的处理
        """
        pass

    @property
    def to_dict(self):
        propertys = {}
        for key, value in self.__dict__.items():
            if key not in (
                    "__name__",
                    "__table_name__",
                    "__name_underline__",
                    "__update_key__",
                    "__unique_key__",
                    "__pipelines__",
                    "__pipeline_routes__",
                    "__schema_version__",
            ):
                if key.startswith(f"_{self.__class__.__name__}"):
                    key = key.replace(f"_{self.__class__.__name__}", "")
                propertys[key] = value

        return propertys

    def to_sql(self, auto_update=False, update_columns=()):
        return tools.make_insert_sql(
            self.table_name, self.to_dict, auto_update, update_columns
        )

    @property
    def item_name(self):
        return self.__name__ or self.__class__.__name__

    @item_name.setter
    def item_name(self, name):
        self.__name__ = name
        self.__table_name__ = re.sub("_item$", "", self.name_underline)

    @property
    def table_name(self):
        if not self.__table_name__:
            self.__table_name__ = re.sub("_item$", "", self.name_underline)
        return self.__table_name__

    @table_name.setter
    def table_name(self, name):
        self.__table_name__ = name
        self.__name__ = tools.key2hump(name) + "Item"

    @property
    def name_underline(self):
        if not self.__name_underline__:
            self.__name_underline__ = tools.key2underline(self.item_name)

        return self.__name_underline__

    @name_underline.setter
    def name_underline(self, name):
        self.__name_underline__ = name

    @property
    def unique_key(self):
        return self.__unique_key__ or self.__class__.__unique_key__

    @unique_key.setter
    def unique_key(self, keys):
        if isinstance(keys, (tuple, list)):
            self.__unique_key__ = keys
        else:
            self.__unique_key__ = (keys,)

    @property
    def pipelines(self):
        return self.__pipelines__ or self.__class__.__pipelines__

    @pipelines.setter
    def pipelines(self, pipelines):
        if pipelines is None:
            self.__pipelines__ = None
        elif isinstance(pipelines, (tuple, list)):
            self.__pipelines__ = pipelines
        else:
            self.__pipelines__ = (pipelines,)

    @property
    def pipeline_routes(self) -> Optional[Tuple[str, ...]]:
        raw = self.__pipeline_routes__
        if raw is None:
            raw = self.__class__.__pipeline_routes__
        if raw is None:
            return None
        if isinstance(raw, str):
            val = raw.strip()
            return (val,) if val else None
        cleaned = tuple(str(r).strip() for r in raw if r is not None and str(r).strip())
        return cleaned or None

    @pipeline_routes.setter
    def pipeline_routes(self, routes):
        if routes is None:
            self.__pipeline_routes__ = None
        elif isinstance(routes, str):
            val = routes.strip()
            if not val:
                raise ValueError("pipeline_routes route name must be a non-empty string")
            self.__pipeline_routes__ = (val,)
        elif isinstance(routes, (tuple, list)):
            cleaned = []
            for r in routes:
                if not isinstance(r, str) or not r.strip():
                    raise ValueError(
                        f"pipeline_routes entries must be non-empty strings, got {r!r}"
                    )
                cleaned.append(r.strip())
            self.__pipeline_routes__ = tuple(cleaned) if cleaned else None
        else:
            raise TypeError(
                f"pipeline_routes must be str, sequence of str, or None, got {type(routes).__name__}"
            )

    @property
    def fingerprint(self):
        data = self.to_dict
        if not data:
            return None
        if self.unique_key:
            selected = {
                str(k): (
                    _typed_canonical_value(data[k])
                    if k in data
                    else ["missing", None]
                )
                for k in sorted(str(uk) for uk in self.unique_key)
            }
            if all(v[0] in ("missing", "null") for v in selected.values()):
                return None
        else:
            selected = {
                str(k): _typed_canonical_value(v)
                for k, v in sorted(data.items(), key=lambda kv: str(kv[0]))
                if v is not None
            }
            if not selected:
                return None

        schema_ver_raw = getattr(self, "__schema_version__", None)
        if schema_ver_raw is None:
            schema_ver_raw = getattr(self, "schema_version", 1)
        canonical = json.dumps(
            {
                "v": 2,
                "table": str(self.table_name or ""),
                "schema_version": str(schema_ver_raw),
                "fields": selected,
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]

    def to_UpdateItem(self):
        update_item = UpdateItem(**self.__dict__)
        update_item.item_name = self.item_name
        return update_item


class UpdateItem(Item):
    __update_key__ = []

    def __init__(self, **kwargs):
        super(UpdateItem, self).__init__(**kwargs)

    @property
    def update_key(self):
        return self.__update_key__ or self.__class__.__update_key__

    @update_key.setter
    def update_key(self, keys):
        if isinstance(keys, (tuple, list)):
            self.__update_key__ = keys
        else:
            self.__update_key__ = (keys,)
