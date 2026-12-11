# -*- coding: utf-8 -*-
"""
OS-level process identity and birth-time verification for WorkerSupervisor.

Prevents PID-reuse false kills by verifying:
1. OS process creation timestamp (Linux `/proc/<pid>/stat` starttime or macOS/BSD `ps lstart`), and
2. Command line ownership (`worker_entry` + `run_id`) when available.
"""

import calendar
from dataclasses import dataclass
import ctypes
import os
import subprocess
import sys
import time
from typing import Any, Optional, Tuple


_WINDOWS_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
_WINDOWS_PROCESS_TERMINATE = 0x0001
_WINDOWS_STILL_ACTIVE = 259
_WINDOWS_ERROR_ACCESS_DENIED = 5
_WINDOWS_EPOCH_DIFF_100NS = 116444736000000000
_win_kernel32_cache: Optional[Any] = None


class _WindowsFileTime(ctypes.Structure):
    _fields_ = [("dwLowDateTime", ctypes.c_uint32), ("dwHighDateTime", ctypes.c_uint32)]


def _filetime_to_unix_seconds(ft: _WindowsFileTime) -> float:
    ticks_100ns = (int(ft.dwHighDateTime) << 32) | int(ft.dwLowDateTime)
    return (ticks_100ns - _WINDOWS_EPOCH_DIFF_100NS) / 10_000_000.0


def _get_win32_kernel32() -> Optional[Any]:
    """Return a Win32 kernel32 handle with explicit 64-bit-safe argtypes/restype."""
    global _win_kernel32_cache
    if _win_kernel32_cache is not None:
        return _win_kernel32_cache
    win_dll = getattr(ctypes, "WinDLL", None)
    if win_dll is not None:
        try:
            from ctypes import wintypes

            k32 = win_dll("kernel32", use_last_error=True)
            k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            k32.OpenProcess.restype = wintypes.HANDLE
            k32.GetExitCodeProcess.argtypes = [
                wintypes.HANDLE,
                ctypes.POINTER(wintypes.DWORD),
            ]
            k32.GetExitCodeProcess.restype = wintypes.BOOL
            k32.GetProcessTimes.argtypes = [
                wintypes.HANDLE,
                ctypes.POINTER(_WindowsFileTime),
                ctypes.POINTER(_WindowsFileTime),
                ctypes.POINTER(_WindowsFileTime),
                ctypes.POINTER(_WindowsFileTime),
            ]
            k32.GetProcessTimes.restype = wintypes.BOOL
            k32.TerminateProcess.argtypes = [wintypes.HANDLE, wintypes.UINT]
            k32.TerminateProcess.restype = wintypes.BOOL
            k32.CloseHandle.argtypes = [wintypes.HANDLE]
            k32.CloseHandle.restype = wintypes.BOOL
            _win_kernel32_cache = k32
            return k32
        except Exception:
            pass
    windll = getattr(ctypes, "windll", None)
    if windll is None:
        return None
    return windll.kernel32


def _windows_pid_is_alive(pid: int, *, kernel32: Optional[Any] = None) -> bool:
    """Check Windows process liveness without calling os.kill(pid, 0) (CTRL_C_EVENT)."""
    k32 = kernel32 if kernel32 is not None else _get_win32_kernel32()
    if k32 is None:
        return False
    handle = k32.OpenProcess(_WINDOWS_PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
    if not handle:
        get_err = getattr(ctypes, "get_last_error", None)
        if callable(get_err) and int(get_err() or 0) == _WINDOWS_ERROR_ACCESS_DENIED:
            return True
        return False
    try:
        exit_code = ctypes.c_uint32(0)
        if k32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
            return int(exit_code.value) == _WINDOWS_STILL_ACTIVE
        return True
    finally:
        try:
            k32.CloseHandle(handle)
        except Exception:
            pass


def terminate_windows_pid(pid: int, exit_code: int = 1, *, kernel32: Optional[Any] = None) -> bool:
    """Force-terminate a Windows process via Win32 TerminateProcess (no SIGKILL on nt)."""
    k32 = kernel32 if kernel32 is not None else _get_win32_kernel32()
    if k32 is None:
        return False
    handle = k32.OpenProcess(_WINDOWS_PROCESS_TERMINATE, False, int(pid))
    if not handle:
        return False
    try:
        return bool(k32.TerminateProcess(handle, int(exit_code)))
    finally:
        try:
            k32.CloseHandle(handle)
        except Exception:
            pass


def _get_windows_process_identity(
    pid: int, *, kernel32: Optional[Any] = None
) -> Optional["ProcessIdentity"]:
    """Query Windows process liveness and creation birth_time via Win32 OpenProcess + GetProcessTimes."""
    k32 = kernel32 if kernel32 is not None else _get_win32_kernel32()
    if k32 is None:
        return None

    handle = k32.OpenProcess(_WINDOWS_PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
    if not handle:
        return None
    try:
        exit_code = ctypes.c_uint32(0)
        if k32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
            if int(exit_code.value) != _WINDOWS_STILL_ACTIVE:
                return None

        creation = _WindowsFileTime()
        exit_ft = _WindowsFileTime()
        kernel_ft = _WindowsFileTime()
        user_ft = _WindowsFileTime()
        birth_time: Optional[float] = None
        if k32.GetProcessTimes(
            handle,
            ctypes.byref(creation),
            ctypes.byref(exit_ft),
            ctypes.byref(kernel_ft),
            ctypes.byref(user_ft),
        ):
            birth_time = _filetime_to_unix_seconds(creation)
        return ProcessIdentity(pid=pid, birth_time=birth_time, cmdline=None)
    finally:
        try:
            k32.CloseHandle(handle)
        except Exception:
            pass


@dataclass(frozen=True)
class ProcessIdentity:
    pid: int
    birth_time: Optional[float]
    cmdline: Optional[str] = None


def _linux_pid_state(pid: int) -> Optional[str]:
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as fh:
            raw = fh.read()
    except OSError:
        return None
    rparen = raw.rfind(")")
    if rparen == -1:
        return None
    fields = raw[rparen + 2 :].split()
    return fields[0] if fields else None


def pid_is_alive(pid: Optional[int]) -> bool:
    if pid is None or pid <= 0:
        return False
    if os.name == "nt":
        # Never fall back to os.kill(pid, 0) on Windows (generates CTRL_C_EVENT!)
        return _windows_pid_is_alive(pid)
    if sys.platform.startswith("linux") and os.path.isdir("/proc"):
        state = _linux_pid_state(pid)
        if state in ("Z", "X", "x"):
            return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _linux_boot_time() -> Optional[float]:
    try:
        with open("/proc/stat", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("btime "):
                    return float(line.split()[1])
    except OSError:
        return None
    return None


def _get_linux_process_identity(pid: int) -> Optional[ProcessIdentity]:
    stat_path = f"/proc/{pid}/stat"
    try:
        with open(stat_path, "r", encoding="utf-8") as fh:
            raw = fh.read()
    except OSError:
        return None

    rparen = raw.rfind(")")
    if rparen == -1:
        return None
    fields = raw[rparen + 2 :].split()
    if len(fields) < 20:
        return None
    # Treat zombie/dead processes as not running
    if fields[0] in ("Z", "X", "x"):
        return None

    birth_time: Optional[float] = None
    try:
        start_ticks = int(fields[19])
        clk_tck = float(os.sysconf("SC_CLK_TCK"))
        btime = _linux_boot_time()
        if btime is not None and clk_tck > 0:
            birth_time = btime + (start_ticks / clk_tck)
    except (ValueError, OSError):
        birth_time = None

    cmdline: Optional[str] = None
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as fh:
            raw_cmd = fh.read()
        if raw_cmd:
            cmdline = " ".join(
                part.decode("utf-8", errors="replace")
                for part in raw_cmd.split(b"\x00")
                if part
            )
    except OSError:
        cmdline = None

    return ProcessIdentity(pid=pid, birth_time=birth_time, cmdline=cmdline)


_ZOMBIE_OR_DEAD = object()


def _probe_posix_ps_identity(pid: int) -> Any:
    """
    Query POSIX `ps` for process state, birth time, and command line.
    Returns ProcessIdentity if live, `_ZOMBIE_OR_DEAD` if confirmed exited/zombie (Z/X),
    or None if `ps` failed / timed out / could not inspect the process.
    """
    env = {"LC_ALL": "C", "TZ": "UTC", "PATH": "/bin:/usr/bin:/sbin:/usr/sbin"}
    try:
        proc = subprocess.run(
            ["ps", "-p", str(int(pid)), "-o", "state=,lstart=,command="],
            capture_output=True,
            text=True,
            timeout=2.0,
            env=env,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None

    if proc.returncode != 0:
        return None

    line = (proc.stdout or "").strip()
    if not line:
        return None

    # Format under LC_ALL=C, TZ=UTC: "S+   Thu Dec 10 23:55:32 2026     python3 -m ..."
    parts = line.split(None, 6)
    if not parts:
        return None
    state = parts[0]
    if state.startswith(("Z", "X")):
        return _ZOMBIE_OR_DEAD
    if len(parts) < 6:
        return ProcessIdentity(pid=pid, birth_time=None, cmdline=line)

    ts_str = " ".join(parts[1:6])
    cmdline = parts[6].strip() if len(parts) >= 7 else None
    birth_time: Optional[float] = None
    try:
        birth_time = float(calendar.timegm(time.strptime(ts_str, "%a %b %d %H:%M:%S %Y")))
    except (ValueError, OverflowError):
        birth_time = None

    return ProcessIdentity(pid=pid, birth_time=birth_time, cmdline=cmdline)


def _get_posix_ps_identity(pid: int) -> Optional[ProcessIdentity]:
    res = _probe_posix_ps_identity(pid)
    if res is _ZOMBIE_OR_DEAD:
        return None
    return res


def get_process_identity(pid: Optional[int]) -> Optional[ProcessIdentity]:
    """Return OS process identity (pid, birth_time, cmdline) or None if PID is not running."""
    if pid is None or pid <= 0:
        return None
    if not pid_is_alive(pid):
        return None
    if sys.platform.startswith("linux") and os.path.isdir("/proc"):
        ident = _get_linux_process_identity(pid)
        if ident is not None:
            return ident
    if os.name == "posix":
        return _get_posix_ps_identity(pid)
    if os.name == "nt":
        return _get_windows_process_identity(pid)
    return ProcessIdentity(pid=pid, birth_time=None, cmdline=None)


def get_process_birth_time(pid: Optional[int]) -> Optional[float]:
    ident = get_process_identity(pid)
    return ident.birth_time if ident is not None else None


def verify_worker_process(
    pid: Optional[int],
    *,
    expected_birth_time: Optional[float] = None,
    expected_run_id: Optional[str] = None,
    require_worker_entry: bool = True,
    birth_time_tolerance: float = 2.0,
) -> Tuple[bool, str]:
    """
    Verify that `pid` is alive AND actually corresponds to the expected Strider worker
    (rather than an unrelated OS process that reused the same PID).

    Returns (matches, reason) where reason is one of:
      "verified" | "not_running" | "birth_time_mismatch" | "cmdline_mismatch" | "identity_unavailable"
    """
    if pid is None or pid <= 0 or not pid_is_alive(pid):
        return False, "not_running"

    ident = get_process_identity(pid)
    if ident is None:
        # Distinguish genuinely exited/zombie processes from live processes whose OS identity
        # could not be inspected (e.g., ps timeout or Win32 ERROR_ACCESS_DENIED).
        if os.name == "posix" and _probe_posix_ps_identity(pid) is _ZOMBIE_OR_DEAD:
            return False, "not_running"
        if pid_is_alive(pid):
            return False, "identity_unavailable"
        return False, "not_running"

    if expected_birth_time is not None:
        if ident.birth_time is None:
            return False, "identity_unavailable"
        if abs(ident.birth_time - float(expected_birth_time)) > float(birth_time_tolerance):
            return False, "birth_time_mismatch"

    if ident.cmdline is not None:
        if expected_run_id and expected_run_id not in ident.cmdline:
            return False, "cmdline_mismatch"
        if require_worker_entry and "worker_entry" not in ident.cmdline:
            return False, "cmdline_mismatch"
    elif expected_run_id is not None and expected_birth_time is None:
        return False, "identity_unavailable"

    return True, "verified"
