# -*- coding: utf-8 -*-
"""
Created on 2020/5/8 2:24 PM
---------
@summary:
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

import re
import sys
from os.path import dirname, join
import os

from curl_cffi import requests as curl_requests


def _ensure_project_cwd_in_sys_path() -> None:
    """
    Add the current Strider project root to sys.path for CLI subcommands
    (`strider create` / `strider retry`) without mutating sys.path on library import.
    """
    project_root = re.sub(r"([\\/]items$)|([\\/]spiders$)", "", os.getcwd())
    if project_root and project_root not in sys.path:
        sys.path.insert(0, project_root)

HELP = """
███████╗████████╗██████╗ ██╗██████╗ ███████╗██████╗
██╔════╝╚══██╔══╝██╔══██╗██║██╔══██╗██╔════╝██╔══██╗
███████╗   ██║   ██████╔╝██║██║  ██║█████╗  ██████╔╝
╚════██║   ██║   ██╔══██╗██║██║  ██║██╔══╝  ██╔══██╗
███████║   ██║   ██║  ██║██║██████╔╝███████╗██║  ██║
╚══════╝   ╚═╝   ╚═╝  ╚═╝╚═╝╚═════╝ ╚══════╝╚═╝  ╚═╝

Version: {version}
Document: https://github.com/ccisnoxx/strider

Usage:
  strider <command> [options] [args]

Available commands:
"""

NEW_VERSION_TIP = """
──────────────────────────────────────────────────────
New version available \033[31m{version}\033[0m → \033[32m{new_version}\033[0m
Run \033[33mpip install --upgrade strider\033[0m to update!
"""

with open(join(dirname(dirname(__file__)), "VERSION"), "rb") as f:
    VERSION = f.read().decode("ascii").strip()


def _print_commands():
    print(HELP.rstrip().format(version=VERSION))
    cmds = {
        "create": "create project、spider、item and so on",
        "shell": "debug response",
        "zip": "zip project",
        "retry": "retry failed request or item",
    }
    for cmdname, cmdclass in sorted(cmds.items()):
        print("  %-13s %s" % (cmdname, cmdclass))

    print('\nUse "strider <command> -h" to see more info about a command')


def check_new_version():
    index_url = (os.getenv("STRIDER_PYPI_SIMPLE_URL") or "").strip()
    if not index_url:
        return
    try:
        from packaging.version import InvalidVersion, Version

        resp = curl_requests.get(index_url, timeout=3, verify=True)
        html = resp.text

        candidates = re.findall(r"strider-([0-9A-Za-z._-]+?)(?:\.tar\.gz|-py)", html)
        parsed = []
        for raw in candidates:
            try:
                parsed.append(Version(raw))
            except InvalidVersion:
                continue
        if not parsed:
            return

        latest = max(parsed)
        current = Version(VERSION)
        if current < latest:
            tip = NEW_VERSION_TIP.format(
                version=f"strider=={current}",
                new_version=f"strider=={latest}",
            )
            if os.name == "nt":
                os.system("")
            print(tip)
    except Exception:
        pass


def execute():
    try:
        args = sys.argv
        if len(args) < 2:
            _print_commands()
            check_new_version()
            return

        _ensure_project_cwd_in_sys_path()

        command = args.pop(1)
        if command == "create":
            from strider.commands import create_builder

            create_builder.main()
        elif command == "shell":
            from strider.commands import shell

            shell.main()
        elif command == "zip":
            from strider.commands import zip

            zip.main()
        elif command == "retry":
            from strider.commands import retry

            retry.main()
        else:
            _print_commands()
    except KeyboardInterrupt:
        pass

    check_new_version()


if __name__ == "__main__":
    execute()
