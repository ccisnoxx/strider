# -*- coding: utf-8 -*-
"""
Created on 2020/4/22 10:45 PM
---------
@summary:
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

from os.path import dirname, join
from sys import version_info

import setuptools

if version_info < (3, 10, 0):
    raise SystemExit("Sorry! feapder requires python 3.10.0 or later.")

with open(join(dirname(__file__), "feapder/VERSION"), "rb") as fh:
    version = fh.read().decode("ascii").strip()

with open("README.md", "r", encoding="utf8") as fh:
    long_description = fh.read()

packages = setuptools.find_packages()
packages.extend(
    [
        "feapder",
        "feapder.templates",
        "feapder.templates.project_template",
        "feapder.templates.project_template.spiders",
        "feapder.templates.project_template.items",
    ]
)

requires = [
    "better-exceptions>=0.2.2",
    "DBUtils>=3.0",
    "parsel>=1.8.1",
    "PyMySQL>=1.1.0",
    "redis>=5.0.0,<9.0.0",
    "curl_cffi>=0.14.0",
    "beautifulsoup4>=4.12.0",
    "ipython>=8.0.0",
    "cryptography>=41.0.0",
    "loguru>=0.5.3",
    "pyperclip>=1.8.2",
    "terminal-layout>=2.1.3",
    "packaging>=21.0",
]

render_requires = [
    "webdriver-manager>=4.0.0",
    "playwright>=1.40.0",
    "selenium>=4.10.0",
]

curl_cffi_requires = [
    "curl_cffi>=0.14.0",
]

requests_compat_requires = [
    "requests>=2.31.0",
]

control_requires = [
    "flask>=3.0.0",
]

metrics_requires = [
    "influxdb>=5.3.1",
]

all_requires = [
    "bitarray>=2.8.0",
    "PyExecJS>=1.5.1",
    "pymongo>=4.0.0",
] + render_requires + control_requires + metrics_requires

setuptools.setup(
    name="feapder",
    version=version,
    author="Boris",
    license="MIT",
    author_email="feapder@qq.com",
    python_requires=">=3.10",
    description="feapder是一款支持分布式、批次采集、数据防丢、报警丰富的python爬虫框架",
    long_description=long_description,
    long_description_content_type="text/markdown",
    install_requires=requires,
    extras_require={
        "all": all_requires,
        "render": render_requires,
        "curl_cffi": curl_cffi_requires,
        "requests_compat": requests_compat_requires,
        "control": control_requires,
        "metrics": metrics_requires,
    },
    entry_points={"console_scripts": ["feapder = feapder.commands.cmdline:execute"]},
    url="https://github.com/Boris-code/feapder.git",
    packages=packages,
    include_package_data=True,
    classifiers=["Programming Language :: Python :: 3"],
)
