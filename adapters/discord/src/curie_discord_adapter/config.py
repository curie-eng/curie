"""Environment configuration for the Discord adapter."""

import json
import time
from pathlib import Path

from pydantic import Field, PrivateAttr, TypeAdapter
from pydantic_settings import BaseSettings, SettingsConfigDict

from .ingress import DiscordBinding

_BINDINGS_ADAPTER: TypeAdapter[list[DiscordBinding]] = TypeAdapter(list[DiscordBinding])
# Guard against coarse filesystem mtime granularity (for example 4ms Linux ticks)
# so an in-place rewrite with the same byte length within the same tick is never
# served from cache.
_STAT_CACHE_SETTLE_NS = 50_000_000


class DiscordConfig(BaseSettings):
    model_config = SettingsConfigDict(
        extra="ignore", populate_by_name=True, validate_default=True
    )

    discord_bot_token: str = Field(
        default="", min_length=1, validation_alias="DISCORD_BOT_TOKEN"
    )
    adapter_secret: str = Field(
        default="", min_length=1, validation_alias="CURIE_DISCORD_ADAPTER_SECRET"
    )
    curie_api_url: str = Field(
        default="http://localhost:8000", validation_alias="CURIE_API_URL"
    )
    bindings: list[DiscordBinding] = Field(
        default_factory=list, validation_alias="CURIE_DISCORD_BINDINGS"
    )
    bindings_path: Path | None = Field(
        default=None, validation_alias="CURIE_DISCORD_BINDINGS_PATH"
    )
    state_path: Path = Field(
        default=Path("/var/lib/curie-discord/state.sqlite3"),
        validation_alias="CURIE_DISCORD_STATE_PATH",
    )
    reply_host: str = Field(default="0.0.0.0", validation_alias="CURIE_DISCORD_REPLY_HOST")
    reply_port: int = Field(default=8080, validation_alias="CURIE_DISCORD_REPLY_PORT")
    placeholder_text: str = Field(
        default="On it. Working on your request.",
        validation_alias="CURIE_DISCORD_PLACEHOLDER_TEXT",
    )

    _bindings_cache_key: tuple[Path, int, int, int] | None = PrivateAttr(default=None)
    _bindings_cache_value: tuple[DiscordBinding, ...] = PrivateAttr(default=())

    def load_bindings(self) -> list[DiscordBinding]:
        """Read the mounted binding map on every ingress selection.

        Environment JSON remains the small local default. Production can mount
        a file and rotate scoped tokens without restarting the Gateway client.
        """

        if self.bindings_path is None:
            return list(self.bindings)
        stat = self.bindings_path.stat()
        cache_key = (self.bindings_path, stat.st_ino, stat.st_mtime_ns, stat.st_size)
        settled = time.time_ns() - stat.st_mtime_ns >= _STAT_CACHE_SETTLE_NS
        if settled and self._bindings_cache_key == cache_key:
            return list(self._bindings_cache_value)
        raw = json.loads(self.bindings_path.read_text())
        parsed = _BINDINGS_ADAPTER.validate_python(raw)
        if settled:
            self._bindings_cache_key = cache_key
            self._bindings_cache_value = tuple(parsed)
        else:
            self._bindings_cache_key = None
            self._bindings_cache_value = ()
        return parsed
