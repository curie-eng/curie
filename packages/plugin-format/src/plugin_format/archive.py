"""Safe archive extraction and bundle-root location -- the single home.

Every lane that unpacks a plugin bundle (the API upload/git-flow path, the
worker's Docker bundle-fetch, the eval-stream suite loader) routes through
``safe_extract`` here so the traversal/symlink/special-file guards live in ONE
audited place. The format is self-sniffed from the bytes (zip, else tar(.gz)),
matching what the callers used to do inline; the upload's stored-key/content-type
concern (``detect_format``) stays with the API where it belongs.

Security model -- an entry is rejected (never extracted) when it:
  * is absolute or contains a ``..`` traversal component, in zip OR tar; or
  * is a link (symlink/hardlink) or a special file (FIFO/device) -- no links at
    all, uniform across zip and tar. Python's ``zipfile`` would materialize a
    symlink-flagged entry as a plain file, so the zip path checks the unix mode
    in the high 16 external-attr bits explicitly (the gap #73 closes).

ADR-0059 decision 3 adds two more bounds, checked in the same pre-scan pass
before anything is written: the archive's **total uncompressed size** and its
**compression ratio** (total uncompressed bytes / bytes of the archive itself).
Both are a full-archive refusal, not a partial unpack -- an archive that would
exceed either is rejected before ``extractall``/``tf.extractall`` ever runs, so
a zip-bomb-shaped archive writes nothing to disk. The ratio is computed against
the whole archive's byte length rather than a per-entry compressed size because
tar(.gz) compresses the whole stream, not per-member, so per-member compressed
sizes do not exist there; using the same denominator for zip keeps one uniform
rule across both formats.

#815 adds a third bound -- a cap on the **number of members** -- and, crucially,
enforces both it and the uncompressed-size cap INCREMENTALLY during the pre-scan
rather than after the full member list is materialized. The tar pre-scan walks
the stream one header at a time (``for m in tf``) instead of ``getmembers()``,
which for a ``.tar.gz`` would decompress the entire stream up front; so a small
archive with a huge member count, or one declaring a single huge member (a
decompression bomb), is refused mid-walk before hundreds of MiB of TarInfo
objects are built or the bomb's body is decompressed.
"""

import io
import os
import shutil
import stat
import tarfile
import tempfile
import zipfile
import zlib
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

from .manifest import resolve_manifest

# Generous defaults: they bound a runaway archive, not ordinary bundle content
# (source, skill docs, small fixtures). Both are operator-overridable by every
# caller (the API's Settings, the worker's WorkerConfig) rather than fixed here;
# these are only the fallback for a caller that does not pass its own.
DEFAULT_MAX_UNCOMPRESSED_BYTES = 1024 * 1024 * 1024  # 1 GiB
# A legitimate source/text bundle rarely compresses past ~10x; a classic zip
# bomb (e.g. a large run of a single repeated byte) routinely clears 1000x.
# 100x sits well above real bundles and well below a bomb's typical ratio.
DEFAULT_MAX_COMPRESSION_RATIO = 100.0
# A cap on the NUMBER of archive members, enforced INCREMENTALLY during the
# pre-scan so a many-member archive (e.g. a ~5 MiB tar.gz of hundreds of
# thousands of zero-byte members: total uncompressed 0, so it clears both the
# size and ratio caps, yet materializing one TarInfo per member costs hundreds
# of MiB of RSS) is refused mid-walk rather than after the whole member list is
# built (#815). A real plugin bundle (source, skill docs, small fixtures) has
# hundreds to low thousands of files; 10_000 sits well above that and far below
# the hundreds-of-thousands a member-count DoS needs.
DEFAULT_MAX_MEMBERS = 10_000

# A zip is the one format whose member cap CANNOT be enforced by the in-loop
# pre-scan alone: `zipfile.ZipFile()` parses the entire central directory and
# builds one ZipInfo per entry at CONSTRUCTION, before `_prescan_zip` runs, so
# a many-member zip is fully materialized (hundreds of MiB of RSS for a small
# on-disk archive) before the loop's cap can fire (#815). The cap must be read
# from the end-of-central-directory (EOCD) record and enforced BEFORE the
# ZipFile is opened. These are the fixed-layout constants of that record.
_ZIP_EOCD_SIGNATURE = b"\x50\x4b\x05\x06"  # "PK\x05\x06"
_ZIP_EOCD_MIN_SIZE = 22  # fixed part, before any archive comment
_ZIP_MAX_COMMENT = 0xFFFF  # the comment length field is 16 bits
# The ZIP64 end-of-central-directory LOCATOR, which `zipfile._EndRecData64`
# looks for exactly `sizeEndCentDir64Locator` (20) bytes before the located
# 32-bit EOCD, UNCONDITIONALLY (not gated on the 0xFFFF/0xFFFFFFFF sentinel). If
# present, zipfile reads the 64-bit count/size from the ZIP64 record and
# OVERRIDES the 32-bit fields, so an attacker can patch the auto-emitted 32-bit
# sentinel back to small values while leaving the locator intact and still have
# zipfile materialize the whole central directory (values verified against
# `zipfile.stringEndArchive64Locator` / `zipfile.sizeEndCentDir64Locator`).
_ZIP64_EOCD_LOCATOR_SIGNATURE = b"\x50\x4b\x06\x07"  # "PK\x06\x07"
_ZIP64_EOCD_LOCATOR_SIZE = 20
# A per-member byte budget for the central directory, used to bound the member
# count from the EOCD's declared central-directory SIZE. zipfile parses the
# central directory until it has consumed `size_cd` bytes (it does NOT trust
# the declared entry count to bound that loop), so an attacker cannot evade the
# cap by under-declaring the count -- the SIZE is what bounds zipfile's work.
#
# A central-directory header is 46 FIXED bytes + the file name (+ extra field +
# file comment, both 0 in a normal bundle), so 46 is the smallest a real entry
# can be and `size_cd / 46` is the most entries zipfile can materialize from
# `size_cd` bytes. The old 512 budget (a ~466-byte filename allowance) let a
# compact real central directory of short-named headers pack ~size_cd/46 real
# entries under a size_cd/512 cap -- roughly an 11x entry-count amplification
# over max_members, so a caller could still be pushed to materialize ~106k
# ZipInfos at the default cap by under-declaring the EOCD count (#861).
# Tightening to 128 (the 46-byte minimum header + an 82-byte modest filename
# allowance) cuts the worst case to ~2.8x while still clearing a full
# max_members-file bundle whose paths average up to ~82 chars -- the realistic
# ceiling for nested plugin-bundle paths. The bare 46-byte minimum would close
# the amplification entirely but false-reject realistic medium bundles with
# nested paths, so this keeps the modest allowance the header shape genuinely
# needs (the issue's option 1); max_members is operator-overridable for a bundle
# that legitimately needs more headroom, and size_cd is bounded by the upload
# cap regardless, so the residual amplification stays bounded.
_ZIP_CENTRAL_DIR_BYTES_PER_MEMBER = 128


class UnsupportedArchive(Exception):
    """The bytes are not a recognized zip/tar(.gz), or carry an unsafe entry."""


def _reject_unsafe_path(name: str) -> None:
    """Reject an absolute or traversing member name (shared by zip and tar)."""
    if Path(name).is_absolute() or ".." in Path(name).parts:
        raise UnsupportedArchive(f"unsafe path in archive: {name}")


def _reject_over_size(total_uncompressed: int, max_uncompressed_bytes: int) -> None:
    """Reject once the running (or final) uncompressed total crosses the cap.

    Shared by the incremental pre-scan check and ``_check_bounds`` so both
    raise with the identical message: ``total_uncompressed`` is the sum seen so
    far, which is a lower bound on the full extracted footprint, so tripping it
    mid-walk is sound (the real total can only be larger)."""
    if total_uncompressed > max_uncompressed_bytes:
        raise UnsupportedArchive(
            f"archive would extract to {total_uncompressed} bytes, over the "
            f"{max_uncompressed_bytes} byte limit"
        )


def _reject_over_member_count(count: int, max_members: int) -> None:
    """Reject once the running member count crosses the cap. Called per member
    during the pre-scan, before the next member is materialized, so a
    many-member archive is refused mid-walk (#815)."""
    if count > max_members:
        raise UnsupportedArchive(
            f"archive has more than {max_members} members, over the member-count limit"
        )


def _reject_zip_over_member_count(data: bytes, max_members: int) -> None:
    """Reject a zip whose central directory holds more than ``max_members``
    entries, read from the EOCD record BEFORE ``zipfile.ZipFile`` parses and
    materializes the whole central directory (#815).

    Two signals from the EOCD, both bounded reads of the archive's tail:

    - the declared entry count (precise for an honest archive), and
    - the central-directory byte SIZE, which caps how many entries
      ``zipfile`` will parse regardless of the (attacker-controllable, possibly
      under-declared) count -- ``zipfile`` loops until it has consumed that many
      bytes, so this is the signal that actually bounds its work.

    A ZIP64 record makes the true value overflow the 16/32-bit fields, so it is
    rejected two ways: a 32-bit sentinel (0xFFFF/0xFFFFFFFF) in either field,
    AND -- because ``zipfile`` calls ``_EndRecData64`` UNCONDITIONALLY, not
    gated on that sentinel -- a ZIP64 EOCD locator sitting 20 bytes before the
    located 32-bit EOCD, whose presence lets ``zipfile`` read the real 64-bit
    count and override the 32-bit fields even when an attacker has patched the
    sentinel back down to small values. If no usable EOCD can be located the
    archive is refused outright (#848): the guard must bound the record
    ``zipfile`` will actually act on, so anything we cannot read is a refusal,
    never a silent pass-through to ``ZipFile``.

    The record is located exactly the way ``zipfile._EndRecData`` locates it. It
    first tries the FAST PATH: if the trailing 22 bytes start with the signature
    and end b"\x00\x00" (declared comment length zero), that record is used
    directly and no search happens, even when the signature bytes recur later
    inside the record's own fields. Only if the fast path does not apply does
    CPython search for the LAST signature in the tail window, unpacked where it
    sits, with the declared comment length ignored (it uses it only to slice the
    comment and accepts a short slice silently). A plain ``rfind`` alone diverts
    to an in-field occurrence the fast path would have skipped and false-rejects;
    any locator stricter than CPython's is a bypass by construction: an archive
    whose declared comment does not land at end-of-file still opens, so requiring
    that made one appended byte enough to skip the cap (#848 reopened #815).
    """
    # A superset of every supported CPython's EOCD search window: equal to
    # 3.12/3.13's (22 + 0x10000) and one byte wider than 3.14's (22 + 0xFFFF),
    # so it is never narrower than the bytes any of them scans. A signature only
    # WE can see is harmless: CPython would find none there and raise
    # BadZipFile, so a superset can only fail closed, never accept what CPython
    # rejects.
    tail_len = _ZIP_EOCD_MIN_SIZE + _ZIP_MAX_COMMENT + 1
    tail = data[-tail_len:] if len(data) > tail_len else data
    if (
        len(tail) >= _ZIP_EOCD_MIN_SIZE
        and tail[-_ZIP_EOCD_MIN_SIZE:][:4] == _ZIP_EOCD_SIGNATURE
        and tail[-2:] == b"\x00\x00"
    ):
        # CPython's fast path: a comment-less trailing record is taken as-is,
        # so the signature recurring inside its own fields never diverts the
        # locator the way a plain rfind would.
        start = len(tail) - _ZIP_EOCD_MIN_SIZE
    else:
        start = tail.rfind(_ZIP_EOCD_SIGNATURE)
        if start == -1 or len(tail) - start < _ZIP_EOCD_MIN_SIZE:
            # No signature, or a truncated record: CPython returns None for
            # both, which becomes BadZipFile, so refusing here cannot
            # false-reject an archive zipfile would have opened.
            raise UnsupportedArchive("archive has no readable end-of-central-directory record")
    # A ZIP64 EOCD locator 20 bytes before the record makes zipfile read the
    # real 64-bit count and override the 32-bit fields, so refuse before trusting
    # them -- the 32-bit values are not authoritative once a ZIP64 record is
    # present (an attacker patches the sentinel back down but leaves this intact).
    # Index the locator from its ABSOLUTE position in `data`, mirroring CPython's
    # `_EndRecData64` absolute seek, NOT tail-relative. Tail-relative was a
    # bypass: when the archive is larger than the tail window and rfind lands the
    # EOCD within the window's first 20 bytes (trailing junk or a max-length
    # comment), `start < 20` skipped the check, yet CPython's absolute seek still
    # read the locator and materialized every member (#848 reopened). For a
    # non-truncated tail (len(tail) == len(data)) abs_eocd == start, so this is
    # identical to the old slice; `abs_eocd < 20` maps to `_EndRecData64`'s
    # `offset < 0` early return (no room for a locator, safe to skip).
    abs_eocd = len(data) - len(tail) + start
    if (
        abs_eocd >= _ZIP64_EOCD_LOCATOR_SIZE
        and data[abs_eocd - _ZIP64_EOCD_LOCATOR_SIZE : abs_eocd - _ZIP64_EOCD_LOCATOR_SIZE + 4]
        == _ZIP64_EOCD_LOCATOR_SIGNATURE
    ):
        raise UnsupportedArchive(
            f"archive declares a ZIP64 central directory, over the {max_members} member-count limit"
        )
    eocd = tail[start : start + _ZIP_EOCD_MIN_SIZE]
    total_entries = int.from_bytes(eocd[10:12], "little")
    size_cd = int.from_bytes(eocd[12:16], "little")
    if total_entries == 0xFFFF or size_cd == 0xFFFFFFFF:
        raise UnsupportedArchive(
            f"archive declares a ZIP64 central directory, over the {max_members} member-count limit"
        )
    if total_entries > max_members or size_cd > max_members * _ZIP_CENTRAL_DIR_BYTES_PER_MEMBER:
        raise UnsupportedArchive(
            f"archive has more than {max_members} members, over the member-count limit"
        )


def _check_bounds(
    total_uncompressed: int,
    archive_bytes: int,
    max_uncompressed_bytes: int,
    max_compression_ratio: float,
) -> None:
    """Reject an archive whose declared extracted footprint or compression
    ratio exceeds the caps. Called from the pre-scan, before any entry is
    written, so a violation writes nothing to ``dest``. The size cap is also
    enforced incrementally during the pre-scan (see ``_prescan_*``); this
    re-checks it and adds the ratio check, which needs the final total."""
    _reject_over_size(total_uncompressed, max_uncompressed_bytes)
    ratio = total_uncompressed / max(archive_bytes, 1)
    if ratio > max_compression_ratio:
        raise UnsupportedArchive(
            f"archive compression ratio {ratio:.1f}x (uncompressed "
            f"{total_uncompressed} bytes from {archive_bytes} bytes on disk) "
            f"exceeds the {max_compression_ratio}x limit"
        )


def _prescan_zip(
    zf: zipfile.ZipFile,
    *,
    max_uncompressed_bytes: int,
    max_members: int,
) -> int:
    """Reject unsafe entries; return the total declared uncompressed size.

    The member-count and running-uncompressed-size caps are enforced INSIDE the
    loop (before the next entry is touched), so a many-member or declared-huge
    archive is refused mid-walk rather than after the whole list is walked."""
    total = 0
    count = 0
    for info in zf.infolist():
        count += 1
        _reject_over_member_count(count, max_members)
        _reject_unsafe_path(info.filename)
        # A unix symlink is encoded in the high 16 bits of external_attr;
        # non-unix zips leave those bits 0, so this is a no-op for them.
        if stat.S_ISLNK(info.external_attr >> 16):
            raise UnsupportedArchive(f"link entry not allowed in archive: {info.filename}")
        total += info.file_size
        _reject_over_size(total, max_uncompressed_bytes)
    return total


def _iter_checked_tar_members(
    tf: tarfile.TarFile,
    *,
    archive_bytes: int | None,
    max_uncompressed_bytes: int,
    max_compression_ratio: float | None,
    max_members: int,
) -> Iterator[tarfile.TarInfo]:
    """Yield tar members one header at a time after enforcing safety and size bounds.

    Iterates the tar as a stream (``for m in tf``) rather than calling
    ``getmembers()`` so a many-member archive stops at the cap and a declared
    huge or bomb-shaped member trips the size or ratio check before its body is
    decompressed (#815).
    """
    total = 0
    count = 0
    for m in tf:
        count += 1
        _reject_over_member_count(count, max_members)
        _reject_unsafe_path(m.name)
        if m.issym() or m.islnk():
            raise UnsupportedArchive(f"link entry not allowed in archive: {m.name}")
        if not (m.isreg() or m.isdir()):
            raise UnsupportedArchive(f"special entry not allowed in archive: {m.name}")
        total += m.size
        _reject_over_size(total, max_uncompressed_bytes)
        if archive_bytes is not None and max_compression_ratio is not None:
            _check_bounds(total, archive_bytes, max_uncompressed_bytes, max_compression_ratio)
        yield m
    if archive_bytes is not None and max_compression_ratio is not None:
        _check_bounds(total, archive_bytes, max_uncompressed_bytes, max_compression_ratio)


def _prescan_tar(
    tf: tarfile.TarFile,
    *,
    max_uncompressed_bytes: int,
    max_members: int,
) -> int:
    """Reject unsafe entries; return the total declared uncompressed size."""
    total = 0
    for m in _iter_checked_tar_members(
        tf,
        archive_bytes=None,
        max_uncompressed_bytes=max_uncompressed_bytes,
        max_compression_ratio=None,
        max_members=max_members,
    ):
        total += m.size
    return total


def _rmtree_force(path: Path) -> None:
    if not path.exists():
        return
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass

    def _on_exc(func: Callable[..., Any], target: str, _exc: BaseException) -> None:
        parent = os.path.dirname(target)
        for p in (parent, target):
            try:
                os.chmod(p, 0o700)
            except OSError:
                pass
        func(target)

    shutil.rmtree(path, onexc=_on_exc)


def _move_entry(src: Path, dst: Path) -> None:
    if not dst.exists() and not dst.is_symlink():
        os.rename(src, dst)
        return
    if src.is_dir() and not src.is_symlink() and dst.is_dir() and not dst.is_symlink():
        try:
            os.chmod(src, src.stat().st_mode | 0o700)
        except OSError:
            pass
        for child in list(src.iterdir()):
            _move_entry(child, dst / child.name)
        src.rmdir()
        return
    os.replace(src, dst)


def _extract_zip(
    data: bytes,
    dest: Path,
    max_uncompressed_bytes: int,
    max_compression_ratio: float,
    max_members: int,
) -> None:
    # Enforce the member cap from the EOCD BEFORE opening the ZipFile, which
    # would otherwise materialize the entire central directory up front (#815).
    _reject_zip_over_member_count(data, max_members)
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        total = _prescan_zip(
            zf, max_uncompressed_bytes=max_uncompressed_bytes, max_members=max_members
        )
        _check_bounds(total, len(data), max_uncompressed_bytes, max_compression_ratio)
        zf.extractall(dest)


def _extract_tar(
    tf: tarfile.TarFile,
    dest: Path,
    archive_bytes: int,
    max_uncompressed_bytes: int,
    max_compression_ratio: float,
    max_members: int,
) -> None:
    # Stage extraction in a temporary directory on the same filesystem so any
    # failure leaves dest untouched while still decompressing the tar stream in
    # a single forward pass.
    dest_existed = dest.exists()
    if dest_existed:
        staging = Path(tempfile.mkdtemp(prefix=".curie-extract-", dir=dest))
    elif dest.parent.is_dir():
        staging = Path(tempfile.mkdtemp(prefix=f".{dest.name}.extract-", dir=dest.parent))
    else:
        staging = Path(tempfile.mkdtemp(prefix="curie-extract-"))

    try:
        # filter="data" (py3.12+) is the traversal/special-file backstop; the
        # streaming member gate makes "no links at all" explicit and enforces
        # size, ratio, and member-count caps before each member body is read.
        tf.extractall(
            staging,
            members=_iter_checked_tar_members(
                tf,
                archive_bytes=archive_bytes,
                max_uncompressed_bytes=max_uncompressed_bytes,
                max_compression_ratio=max_compression_ratio,
                max_members=max_members,
            ),
            filter="data",
        )
        if dest_existed:
            # Ensure staging is writable before moving its entries out in case
            # the archive carried a read-only `.` directory entry.
            try:
                os.chmod(staging, staging.stat().st_mode | 0o700)
            except OSError:
                pass
            for entry in list(staging.iterdir()):
                _move_entry(entry, dest / entry.name)
            staging.rmdir()
        else:
            dest.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.rename(staging, dest)
            except OSError:
                shutil.move(str(staging), str(dest))
    finally:
        _rmtree_force(staging)


def safe_extract(
    data: bytes,
    dest: Path,
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    max_members: int = DEFAULT_MAX_MEMBERS,
) -> None:
    """Extract ``data`` (zip or tar(.gz)) into ``dest``, refusing unsafe entries.

    Raises ``UnsupportedArchive`` on an unrecognized archive, any absolute,
    traversing, link, or special-file entry, or an archive whose member count,
    total uncompressed size, or compression ratio exceeds the given caps --
    nothing is written in that case beyond what a rejected member's predecessors
    may have already unpacked (in practice nothing, since the whole pre-scan,
    including the bound checks, runs before extraction starts). The member-count
    and uncompressed-size caps are enforced incrementally during the pre-scan,
    so a many-member or decompression-bomb archive is refused mid-walk rather
    than after the full member list is materialized.
    """
    if zipfile.is_zipfile(io.BytesIO(data)):
        _extract_zip(data, dest, max_uncompressed_bytes, max_compression_ratio, max_members)
        return
    for mode in ("r:gz", "r:"):
        try:
            with tarfile.open(fileobj=io.BytesIO(data), mode=mode) as tf:
                _extract_tar(
                    tf,
                    dest,
                    len(data),
                    max_uncompressed_bytes,
                    max_compression_ratio,
                    max_members,
                )
            return
        except (tarfile.TarError, EOFError, zlib.error):
            continue
    raise UnsupportedArchive("data is not a recognized zip or tar(.gz) archive")


def check_archive_bounds(
    data: bytes,
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    max_members: int = DEFAULT_MAX_MEMBERS,
) -> None:
    """Validate an archive's size/ratio bounds without extracting anything.

    Runs the identical safety pre-scan ``safe_extract`` runs before unpacking
    (unsafe paths, links, special files, uncompressed-size and
    compression-ratio caps) but stops there -- nothing is ever written to disk,
    so this is cheap to run against an already-stored bundle's bytes.

    This is what a deploy-time revalidation of an already-stored bundle calls
    (ADR-0059 decision 3's backward-compatibility commitment): a bundle stored
    under a previous, looser (or absent) cap is checked against the CURRENT
    caps before it is handed to a sandbox substrate to fetch and extract, so an
    oversized legacy bundle fails here with a clear, actionable error instead of
    surfacing as an opaque init-container failure or a mid-extract eviction on
    the node.
    """
    if zipfile.is_zipfile(io.BytesIO(data)):
        # Same EOCD pre-check as the extract path: bound the member count before
        # ZipFile materializes the central directory (#815).
        _reject_zip_over_member_count(data, max_members)
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            total = _prescan_zip(
                zf,
                max_uncompressed_bytes=max_uncompressed_bytes,
                max_members=max_members,
            )
        _check_bounds(total, len(data), max_uncompressed_bytes, max_compression_ratio)
        return
    for mode in ("r:gz", "r:"):
        try:
            with tarfile.open(fileobj=io.BytesIO(data), mode=mode) as tf:
                total = _prescan_tar(
                    tf,
                    max_uncompressed_bytes=max_uncompressed_bytes,
                    max_members=max_members,
                )
            _check_bounds(total, len(data), max_uncompressed_bytes, max_compression_ratio)
            return
        except (tarfile.TarError, EOFError, zlib.error):
            continue
    raise UnsupportedArchive("data is not a recognized zip or tar(.gz) archive")


def _has_manifest(directory: Path) -> bool:
    return resolve_manifest(directory) is not None


def bundle_root(extracted: Path) -> Path:
    """The directory to validate/mount: unwrap a single top-level folder if present.

    A manifest at the extraction root means the archive was made flat; otherwise
    a common ``tar czf bundle.tgz myplugin/`` wraps everything in one directory,
    so descend into it when that single subdir carries the manifest.
    """
    if _has_manifest(extracted):
        return extracted
    subdirs = [p for p in extracted.iterdir() if p.is_dir()]
    if len(subdirs) == 1 and _has_manifest(subdirs[0]):
        return subdirs[0]
    return extracted
