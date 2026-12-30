import http.client
import ssl
import time
from dataclasses import dataclass
from threading import Lock
from urllib.parse import urlsplit

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from ._errors import ProofRefused
from ._wire import PATHS, Profile, parse_jwks

_CACHE_SECONDS = 60
_MAX_JWKS_BYTES = 64 * 1024
_PROFILES: tuple[Profile, Profile] = ("workload", "approval")


@dataclass(frozen=True, slots=True)
class OnlineKeys:
    https_origin: str
    ca_pem: bytes


@dataclass(frozen=True, slots=True)
class PinnedKeys:
    workload_jwks: bytes
    approval_jwks: bytes


TrustedKeySets = OnlineKeys | PinnedKeys
KeySet = dict[str, Ed25519PublicKey]


def _disjoint(workload: KeySet, approval: KeySet) -> None:
    if workload.keys() & approval.keys():
        raise ValueError("proof purposes share a signing key")


@dataclass(frozen=True, slots=True)
class _Cached:
    keys: KeySet
    expires_at: float


class KeySets:
    def __init__(self, settings: TrustedKeySets) -> None:
        self._lock = Lock()
        self._cache: dict[Profile, _Cached] = {}
        self._next_probe: dict[Profile, float] = {}
        self._pinned: dict[Profile, KeySet] | None = None
        if isinstance(settings, PinnedKeys):
            workload = parse_jwks(settings.workload_jwks)
            approval = parse_jwks(settings.approval_jwks)
            _disjoint(workload, approval)
            self._pinned = {"workload": workload, "approval": approval}
            return

        origin = urlsplit(settings.https_origin)
        if (
            origin.scheme != "https"
            or not origin.hostname
            or origin.username is not None
            or origin.path not in ("", "/")
            or "?" in settings.https_origin
            or "#" in settings.https_origin
            or any(c.isspace() or ord(c) < 32 for c in settings.https_origin)
        ):
            raise ValueError("expected an HTTPS origin")
        self._host = origin.hostname
        self._port = origin.port
        self._tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self._tls.minimum_version = ssl.TLSVersion.TLSv1_2
        self._tls.verify_flags |= ssl.VERIFY_X509_STRICT
        self._tls.load_verify_locations(cadata=settings.ca_pem.decode("ascii"))

    def _fetch(self, profile: Profile) -> _Cached:
        connection = http.client.HTTPSConnection(
            self._host, self._port, context=self._tls, timeout=5
        )
        try:
            connection.request("GET", PATHS[profile], headers={"Accept": "application/json"})
            with connection.getresponse() as response:
                if response.status != 200:
                    raise ValueError("JWKS endpoint did not return 200")
                raw = response.read(_MAX_JWKS_BYTES + 1)
                if len(raw) > _MAX_JWKS_BYTES:
                    raise ValueError("JWKS response is too large")
            return _Cached(parse_jwks(raw), time.monotonic() + _CACHE_SECONDS)
        except (OSError, http.client.HTTPException, ValueError, RecursionError):
            raise ProofRefused("authority_unavailable") from None
        finally:
            connection.close()

    def _online(self, profile: Profile, kid: str) -> Ed25519PublicKey | None:
        with self._lock:
            now = time.monotonic()
            sets = self._cache.copy()
            refreshed = set()
            for purpose in _PROFILES:
                previous = sets.get(purpose)
                if previous is None or previous.expires_at <= now:
                    sets[purpose] = self._fetch(purpose)
                    refreshed.add(purpose)

            probe_time = time.monotonic()
            if kid not in sets[profile].keys and probe_time >= self._next_probe.get(profile, 0):
                self._next_probe[profile] = probe_time + _CACHE_SECONDS
                if profile not in refreshed:
                    try:
                        sets[profile] = self._fetch(profile)
                    except ProofRefused:
                        if sets[profile].expires_at <= time.monotonic():
                            raise

            try:
                _disjoint(sets["workload"].keys, sets["approval"].keys)
            except ValueError:
                self._cache.clear()
                raise ProofRefused("authority_unavailable") from None
            self._cache = sets
            if any(keyset.expires_at <= time.monotonic() for keyset in sets.values()):
                raise ProofRefused("authority_unavailable")
            return sets[profile].keys.get(kid)

    def get(self, profile: Profile, kid: str) -> Ed25519PublicKey:
        if self._pinned is not None:
            key = self._pinned[profile].get(kid)
        else:
            key = self._online(profile, kid)
        if key is None:
            raise ProofRefused("unknown_key")
        return key
