"""Verify private implementation listeners against every Linux task address."""

from __future__ import annotations

import asyncio
import ctypes
import errno
import ipaddress
import logging
import socket


class _IfAddrs(ctypes.Structure):
    pass


_IfAddrs._fields_ = [
    ("next", ctypes.POINTER(_IfAddrs)),
    ("name", ctypes.c_char_p),
    ("flags", ctypes.c_uint),
    ("address", ctypes.c_void_p),
    ("netmask", ctypes.c_void_p),
    ("broadcast", ctypes.c_void_p),
    ("data", ctypes.c_void_p),
]


def non_loopback_addresses() -> tuple[str, ...]:
    """Enumerate all IPv4/IPv6 interface addresses, including secondary addresses."""

    libc = ctypes.CDLL(None, use_errno=True)
    libc.getifaddrs.argtypes = [ctypes.POINTER(ctypes.POINTER(_IfAddrs))]
    libc.getifaddrs.restype = ctypes.c_int
    libc.freeifaddrs.argtypes = [ctypes.POINTER(_IfAddrs)]
    head = ctypes.POINTER(_IfAddrs)()
    if libc.getifaddrs(ctypes.byref(head)) != 0:
        raise OSError(ctypes.get_errno(), "cannot enumerate task network addresses")
    addresses: set[str] = set()
    try:
        item = head
        while item:
            pointer = item.contents.address
            if pointer:
                family = ctypes.cast(pointer, ctypes.POINTER(ctypes.c_ushort)).contents.value
                if family in {socket.AF_INET, socket.AF_INET6}:
                    offset, size = (4, 4) if family == socket.AF_INET else (8, 16)
                    address = ipaddress.ip_address(ctypes.string_at(pointer + offset, size))
                    if not address.is_loopback and not address.is_unspecified:
                        text = str(address)
                        if address.version == 6 and address.is_link_local:
                            scope = ctypes.c_uint32.from_address(pointer + 24).value
                            text += f"%{scope}"
                        addresses.add(text)
            item = item.contents.next
    finally:
        libc.freeifaddrs(head)
    return tuple(sorted(addresses))


async def _connects(host: str, port: int) -> bool:
    """True when the connect succeeds, False when the peer refuses it.

    Any other failure is inconclusive and propagates: the connect never reached
    the listener, so it says nothing about whether the listener is there.
    """

    try:
        _, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=1)
    except ConnectionRefusedError:
        return False
    writer.close()
    await writer.wait_closed()
    return True


# Readiness only: a loopback address that cannot be connected to is not ready
# yet. Never use this to prove isolation, where an unusable connect proves
# nothing (EADDRNOTAVAIL also means ephemeral port exhaustion).
_NOT_READY_ERRNOS = frozenset({errno.EADDRNOTAVAIL, errno.ENETUNREACH, errno.EHOSTUNREACH})


async def reachable(host: str, port: int) -> bool:
    try:
        return await _connects(host, port)
    except OSError as error:
        if error.errno in _NOT_READY_ERRNOS:
            return False
        raise


async def require_loopback_only(ports: tuple[int, ...]) -> None:
    """Refuse unless every non-loopback address positively refuses every port.

    An inconclusive probe (no route, address not assignable, timeout) fails
    closed: the listener could not be proven private.
    """

    logger = logging.getLogger("curie_connector_proxy")
    for host in non_loopback_addresses():
        for port in ports:
            try:
                exposed = await _connects(host, port)
            except OSError as error:
                logger.error("could not verify the implementation listener is private")
                raise ValueError(
                    "implementation listener isolation could not be verified"
                ) from error
            if exposed:
                logger.error("implementation listener is reachable outside task loopback")
                raise ValueError("implementation listener must bind only task loopback")
