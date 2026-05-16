"""
Discord Music Bot - 2025
Stack: discord.py 2.x + yt-dlp + FFmpeg + spotipy
Commands: /connect, /play, /pause, /resume, /skip, /stop, /queue,
          /nowplaying, /volume, /leave, /shuffle, /loop, /remove,
          /move, /jump, /search, /history, /playlist, /seek,
          /autoplay, /effect, /settings

Features:
  - YouTube URL and search query support
  - Spotify playlist, album, and track URL support (resolves → YouTube search)
  - Auto-disconnect after configurable idle time
  - Loop modes: off / song / queue
  - Shuffle queue
  - Remove / move / jump to queue positions
  - Interactive search (select menu)
  - Session history with re-queue support
  - Saved named playlists (SQLite)
  - Seek to timestamp (re-streams with FFmpeg -ss)
  - Autoplay (related video when queue empties)
  - Audio effects: nightcore, bassboost, vaporwave, speed
  - Per-guild settings: volume, auto-disconnect timeout
  - Paginated queue display
"""

import asyncio
import json
import os
import sqlite3
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor

import discord
import spotipy
import yt_dlp
from discord import app_commands
from discord.ext import commands, tasks
from spotipy.oauth2 import SpotifyClientCredentials

# ── Config ────────────────────────────────────────────────────────────────────
TOKEN                 = os.environ.get("DISCORD_TOKEN",          "YOUR_BOT_TOKEN_HERE")
SPOTIFY_CLIENT_ID     = os.environ.get("SPOTIFY_CLIENT_ID",     "YOUR_SPOTIFY_CLIENT_ID")
SPOTIFY_CLIENT_SECRET = os.environ.get("SPOTIFY_CLIENT_SECRET", "YOUR_SPOTIFY_CLIENT_SECRET")

DEFAULT_AUTO_DISCONNECT_SECONDS = 300   # 5 minutes
DEFAULT_VOLUME                  = 0.5
QUEUE_PAGE_SIZE                 = 10
HISTORY_MAX                     = 50

# Bounded executor — prevents yt-dlp calls from starving the event loop
# when many songs are resolving at once (e.g. large Spotify playlists)
EXECUTOR = ThreadPoolExecutor(max_workers=4)

# ── SQLite Setup ──────────────────────────────────────────────────────────────
DB_PATH = "music_bot.db"

def db_connect() -> sqlite3.Connection:
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    return con

def init_db():
    with db_connect() as con:
        con.executescript("""
            CREATE TABLE IF NOT EXISTS guild_settings (
                guild_id    INTEGER PRIMARY KEY,
                volume      REAL    NOT NULL DEFAULT 0.5,
                auto_dc_sec INTEGER NOT NULL DEFAULT 300
            );
            CREATE TABLE IF NOT EXISTS playlists (
                id        INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id  INTEGER NOT NULL,
                name      TEXT    NOT NULL,
                tracks    TEXT    NOT NULL,   -- JSON array of {query, label}
                UNIQUE(guild_id, name)
            );
        """)

init_db()

def get_guild_settings(guild_id: int) -> dict:
    with db_connect() as con:
        row = con.execute(
            "SELECT volume, auto_dc_sec FROM guild_settings WHERE guild_id=?", (guild_id,)
        ).fetchone()
    if row:
        return {"volume": row["volume"], "auto_dc_sec": row["auto_dc_sec"]}
    return {"volume": DEFAULT_VOLUME, "auto_dc_sec": DEFAULT_AUTO_DISCONNECT_SECONDS}

def save_guild_settings(guild_id: int, volume: float, auto_dc_sec: int):
    with db_connect() as con:
        con.execute("""
            INSERT INTO guild_settings (guild_id, volume, auto_dc_sec)
            VALUES (?, ?, ?)
            ON CONFLICT(guild_id) DO UPDATE SET volume=excluded.volume, auto_dc_sec=excluded.auto_dc_sec
        """, (guild_id, volume, auto_dc_sec))

# ── Spotify Client ────────────────────────────────────────────────────────────
sp = spotipy.Spotify(
    auth_manager=SpotifyClientCredentials(
        client_id=SPOTIFY_CLIENT_ID,
        client_secret=SPOTIFY_CLIENT_SECRET,
    )
)

# ── yt-dlp Options ────────────────────────────────────────────────────────────
# Prefer pure audio-only streams in this order:
#   1. opus in webm container (best for Discord — no transcode needed)
#   2. any m4a audio-only
#   3. any audio-only stream
#   4. absolute fallback
# "bestaudio/best" is intentionally avoided because it can pick DASH muxed
# video+audio streams, which FFmpeg has to demux on the fly → tempo drift.
YTDL_FORMAT = (
    "bestaudio[ext=webm][acodec=opus]"
    "/bestaudio[ext=m4a]"
    "/bestaudio[ext=webm]"
    "/bestaudio"
)

YTDL_OPTIONS = {
    "format": YTDL_FORMAT,
    "noplaylist": True,
    "quiet": True,
    "no_warnings": True,
    "default_search": "ytsearch",
    "source_address": "0.0.0.0",
    # Prefer formats that don't require merging (avoids DASH demux on the fly)
    "merge_output_format": None,
    # YouTube throttles bots — re-request the fragment if speed drops below
    # this threshold. yt-dlp will switch to a different CDN node automatically.
    "throttled_rate": "100K",
    # Retry the full download and individual fragments on transient errors.
    # This is the main defence against mid-song glitches from CDN hiccups.
    "retries": 10,
    "fragment_retries": 10,
    # Keep retrying on connection errors rather than immediately failing
    "skip_unavailable_fragments": False,
}

# Search-only instance — no throttle/retry needed, just needs to be fast
YTDL_SEARCH_OPTIONS = {
    **YTDL_OPTIONS,
    "noplaylist": True,
    "quiet": True,
}

ytdl        = yt_dlp.YoutubeDL(YTDL_OPTIONS)
ytdl_search = yt_dlp.YoutubeDL(YTDL_SEARCH_OPTIONS)

# ── Stream URL Cache ──────────────────────────────────────────────────────────
# YouTube stream URLs are valid for ~6 hours. Caching them avoids a full
# yt-dlp round-trip on every seek — seeks within the cache window reuse the
# same URL and just pass a different -ss to FFmpeg, making them near-instant.
# Cache key: webpage_url  →  {"url": stream_url, "data": full_data, "expires": float}
_stream_cache: dict[str, dict] = {}
STREAM_CACHE_TTL = 4 * 3600  # 4 hours — conservative vs YouTube's ~6 h

def _cache_get(webpage_url: str) -> dict | None:
    entry = _stream_cache.get(webpage_url)
    if entry and time.time() < entry["expires"]:
        return entry
    _stream_cache.pop(webpage_url, None)
    return None

def _cache_set(webpage_url: str, data: dict):
    _stream_cache[webpage_url] = {
        "url":     data["url"],
        "data":    data,
        "expires": time.time() + STREAM_CACHE_TTL,
    }

# ── Audio Effects ─────────────────────────────────────────────────────────────
# Every filter chain ends with aresample=48000 to normalize back to Discord's
# expected sample rate. Without this, asetrate-based effects (nightcore,
# vaporwave) cause tempo drift because the sample rate changes but timestamps
# don't reset cleanly.
EFFECTS: dict[str, str] = {
    "none":      "",
    "bassboost": "bass=g=10,aresample=48000",
    "nightcore": "asetrate=48000*1.25,aresample=48000",
    "vaporwave": "asetrate=48000*0.8,aresample=48000",
    "speed":     "atempo=1.5,aresample=48000",
}

def build_ffmpeg_options(seek_seconds: int = 0, effect: str = "none", volume: float = 1.0) -> dict:
    # Input options (before_options):
    #   -ss            : seek at the container level (fast, no decoded-frame discard)
    #   -reconnect*    : recover from dropped HTTP connections mid-stream
    #   -probesize     : give FFmpeg more data to analyse the stream before starting.
    #                    Without this, FFmpeg sometimes mis-detects the sample rate
    #                    or codec on YouTube streams, causing tempo/pitch drift at
    #                    the very start of a song.
    #   -analyzeduration: paired with probesize — lets FFmpeg spend more time on
    #                    initial stream analysis so it locks on correctly first time.
    before_parts = []
    if seek_seconds > 0:
        before_parts.append(f"-ss {seek_seconds}")
    before_parts.extend([
        "-reconnect 1",
        "-reconnect_streamed 1",
        "-reconnect_delay_max 5",
        "-probesize 32M",
        "-analyzeduration 32M",
    ])
    before = " ".join(before_parts)

    # Output filter chain (-af):
    #   effect filters : pitch/speed/EQ transforms selected by the user
    #   aresample=48000: normalise to Discord's native sample rate — mandatory
    #                    after any asetrate-based effect to prevent tempo drift
    #   volume=X       : applied in FFmpeg rather than Python to avoid per-frame
    #                    sample multiplication in the hot path (micro-stutter fix)
    #   apad           : pad output with silence if FFmpeg runs out of data before
    #                    the declared duration. Without this, a momentary CDN
    #                    hiccup causes FFmpeg to speed up to "catch up", producing
    #                    the random fast-forward artifact you hear. Silence padding
    #                    keeps wall-clock timing correct.
    filters = []
    effect_filter = EFFECTS.get(effect, "")
    if effect_filter:
        filters.append(effect_filter)
    filters.append(f"aresample=48000")
    filters.append(f"volume={volume:.4f}")
    filters.append("apad")

    options = f"-vn -af {','.join(filters)}"
    return {"before_options": before, "options": options}

# ── Spotify Helpers ───────────────────────────────────────────────────────────
def is_spotify_playlist(url: str) -> bool:
    return "open.spotify.com/playlist/" in url

def is_spotify_album(url: str) -> bool:
    return "open.spotify.com/album/" in url

def is_spotify_track(url: str) -> bool:
    return "open.spotify.com/track/" in url

def get_spotify_playlist_tracks(url: str) -> list[str]:
    playlist_id = url.split("/playlist/")[1].split("?")[0]
    results = sp.playlist_tracks(playlist_id)
    tracks = []
    while results:
        for item in results["items"]:
            track = item.get("track")
            if not track:
                continue
            artist = track["artists"][0]["name"]
            title  = track["name"]
            tracks.append(f"{artist} - {title}")
        results = sp.next(results) if results["next"] else None
    return tracks

def get_spotify_album_tracks(url: str) -> list[str]:
    album_id = url.split("/album/")[1].split("?")[0]
    results  = sp.album_tracks(album_id)
    tracks   = []
    while results:
        for item in results["items"]:
            artist = item["artists"][0]["name"]
            title  = item["name"]
            tracks.append(f"{artist} - {title}")
        results = sp.next(results) if results["next"] else None
    return tracks

def get_spotify_track(url: str) -> str:
    track_id = url.split("/track/")[1].split("?")[0]
    track    = sp.track(track_id)
    artist   = track["artists"][0]["name"]
    title    = track["name"]
    return f"{artist} - {title}"

# ── Audio Source ──────────────────────────────────────────────────────────────
class YTDLSource(discord.AudioSource):
    def __init__(self, source: discord.FFmpegOpusAudio, *, data: dict):
        self._source   = source
        self.data      = data
        self.title     = data.get("title", "Unknown")
        self.url       = data.get("webpage_url", "")
        self.duration  = data.get("duration", 0)
        self.thumbnail = data.get("thumbnail", "")
        self.related   = data.get("related_videos") or []

    def read(self) -> bytes:
        return self._source.read()

    def is_opus(self) -> bool:
        return self._source.is_opus()

    def cleanup(self):
        self._source.cleanup()

    @classmethod
    async def _resolve(cls, query: str, loop: asyncio.AbstractEventLoop) -> dict:
        """
        Resolve a query to a full yt-dlp data dict, using the stream cache
        where possible to avoid redundant yt-dlp round-trips (e.g. on seek).
        """
        if not query.startswith("http"):
            query = f"ytsearch:{query}"

        data = await loop.run_in_executor(
            EXECUTOR, lambda: ytdl.extract_info(query, download=False)
        )
        if "entries" in data:
            data = data["entries"][0]

        # Flat entry — need to re-extract for the actual stream URL
        if "url" not in data and "webpage_url" in data:
            webpage_url = data["webpage_url"]
            cached = _cache_get(webpage_url)
            if cached:
                return cached["data"]
            data = await loop.run_in_executor(
                EXECUTOR, lambda: ytdl.extract_info(webpage_url, download=False)
            )

        # Cache by webpage_url so seeks can reuse the same stream URL
        if "webpage_url" in data and "url" in data:
            _cache_set(data["webpage_url"], data)

        return data

    @classmethod
    async def from_query(
        cls,
        query: str,
        *,
        loop: asyncio.AbstractEventLoop,
        seek_seconds: int = 0,
        effect: str = "none",
        volume: float = DEFAULT_VOLUME,
        cached_data: dict | None = None,  # pass pre-fetched data to skip yt-dlp
    ):
        loop = loop or asyncio.get_event_loop()

        # Use pre-fetched data if available (pre-buffer path), otherwise resolve
        if cached_data:
            data = cached_data
        else:
            # For seeks on an already-playing song, try the stream cache first
            # so we don't make a full yt-dlp request just to change the -ss flag.
            webpage_url = query if query.startswith("http") else None
            if webpage_url and not seek_seconds == 0:
                cached = _cache_get(webpage_url)
                if cached:
                    data = cached["data"]
                else:
                    data = await cls._resolve(query, loop)
            else:
                data = await cls._resolve(query, loop)

        stream_url  = data["url"]
        ffmpeg_opts = build_ffmpeg_options(
            seek_seconds=seek_seconds, effect=effect, volume=volume
        )

        # bitrate=128 — Discord supports 128 kbps in boosted servers and 96 kbps
        # in standard ones. Explicitly setting 128 gives the best quality for
        # music; Discord will re-encode down if the server tier requires it.
        opus_source = discord.FFmpegOpusAudio(stream_url, bitrate=128, **ffmpeg_opts)
        return cls(opus_source, data=data)

    @classmethod
    async def search(cls, query: str, *, loop: asyncio.AbstractEventLoop, max_results: int = 5) -> list[dict]:
        loop = loop or asyncio.get_event_loop()
        data = await loop.run_in_executor(
            EXECUTOR,
            lambda: ytdl_search.extract_info(f"ytsearch{max_results}:{query}", download=False),
        )
        results = []
        for entry in (data.get("entries") or []):
            results.append({
                "title":    entry.get("title", "Unknown"),
                "url":      entry.get("webpage_url", ""),
                "duration": entry.get("duration", 0),
                "query":    entry.get("webpage_url", entry.get("title", query)),
            })
        return results

# ── Loop Mode ─────────────────────────────────────────────────────────────────
class LoopMode:
    OFF   = "off"
    SONG  = "song"
    QUEUE = "queue"

# ── Per-Guild State ───────────────────────────────────────────────────────────
class GuildPlayer:
    def __init__(self, guild_id: int):
        settings              = get_guild_settings(guild_id)
        self.guild_id         = guild_id
        self.queue: deque[dict] = deque()   # {"query": str, "label": str}
        self.current: YTDLSource | None = None
        self.current_entry: dict | None = None  # raw entry for loop/seek
        self.loop_mode        = LoopMode.OFF
        self.effect           = "none"
        self.volume: float    = settings["volume"]
        self.auto_dc_sec: int = settings["auto_dc_sec"]
        self.autoplay: bool   = False
        self.history: deque[dict] = deque(maxlen=HISTORY_MAX)
        self.play_start_time: float = 0.0
        self._seeking: bool   = False  # blocks play_next from firing during a seek
        # Pre-buffer: resolved yt-dlp data for the next queue entry, fetched
        # in the background while the current song is still playing so there's
        # no gap between tracks.
        self._prefetch_entry: dict | None = None   # the queue entry being prefetched
        self._prefetch_data:  dict | None = None   # the resolved yt-dlp data

    def is_empty(self) -> bool:
        return len(self.queue) == 0

    def save_settings(self):
        save_guild_settings(self.guild_id, self.volume, self.auto_dc_sec)

# ── Bot Setup ─────────────────────────────────────────────────────────────────
intents = discord.Intents.default()
intents.message_content = True
intents.voice_states    = True

bot = commands.Bot(command_prefix="!", intents=intents)
guild_players: dict[int, GuildPlayer] = {}
empty_since:   dict[int, float]       = {}


def get_guild_player(guild_id: int) -> GuildPlayer:
    if guild_id not in guild_players:
        guild_players[guild_id] = GuildPlayer(guild_id)
    return guild_players[guild_id]

# ── Helpers ───────────────────────────────────────────────────────────────────
def format_duration(seconds: int) -> str:
    if not seconds:
        return "?:??"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"

def progress_bar(elapsed: int, total: int, width: int = 20) -> str:
    if not total:
        return ""
    filled = int(width * elapsed / total)
    bar    = "█" * filled + "░" * (width - filled)
    return f"`{format_duration(elapsed)}` [{bar}] `{format_duration(total)}`"

def parse_time(time_str: str) -> int:
    """Parse 'm:ss' or 'h:mm:ss' or raw seconds into total seconds."""
    parts = time_str.strip().split(":")
    try:
        parts = [int(p) for p in parts]
        if len(parts) == 1:
            return parts[0]
        if len(parts) == 2:
            return parts[0] * 60 + parts[1]
        if len(parts) == 3:
            return parts[0] * 3600 + parts[1] * 60 + parts[2]
    except ValueError:
        pass
    return -1

async def _prefetch_next(guild_player: GuildPlayer):
    """
    Resolve the yt-dlp data for the next queue entry in the background.
    Called immediately after playback starts so the data is ready by the time
    the current song finishes, eliminating the inter-track gap.
    """
    if guild_player.is_empty():
        guild_player._prefetch_entry = None
        guild_player._prefetch_data  = None
        return
    entry = guild_player.queue[0]  # peek without consuming
    if guild_player._prefetch_entry == entry:
        return  # already prefetched this one
    guild_player._prefetch_entry = entry
    guild_player._prefetch_data  = None
    try:
        data = await YTDLSource._resolve(entry["query"], bot.loop)
        # Only store if the queue hasn't changed under us
        if guild_player._prefetch_entry is entry:
            guild_player._prefetch_data = data
    except Exception as e:
        print(f"Prefetch failed for {entry.get('label', entry['query'])}: {e}")
        guild_player._prefetch_entry = None

async def play_next(interaction: discord.Interaction, guild_player: GuildPlayer):
    """Play the next song in the queue, honouring loop mode and autoplay."""
    # Bail out if a seek is in progress — the seek command takes over playback
    # directly and will call vc.play() itself. Without this guard, vc.stop()
    # inside /seek triggers after_playing → play_next, which races against the
    # new seek source and either clobbers gp.current or starts the next song.
    if guild_player._seeking:
        return

    vc: discord.VoiceClient = interaction.guild.voice_client
    if not vc:
        return

    # ── Loop current song ─────────────────────────────────────────────────────
    if guild_player.loop_mode == LoopMode.SONG and guild_player.current_entry:
        entry = guild_player.current_entry
        cached_data = None  # always re-fetch for loop to get a fresh stream URL
    else:
        # If loop-queue, re-add the finished song to the back
        if guild_player.loop_mode == LoopMode.QUEUE and guild_player.current_entry:
            guild_player.queue.append(guild_player.current_entry)
            # Invalidate prefetch — queue shape changed
            guild_player._prefetch_entry = None
            guild_player._prefetch_data  = None

        if guild_player.is_empty():
            # ── Autoplay ──────────────────────────────────────────────────────
            if guild_player.autoplay and guild_player.current and guild_player.current.related:
                related     = guild_player.current.related[0]
                related_url = f"https://www.youtube.com/watch?v={related.get('id', '')}"
                entry       = {"query": related_url, "label": f"Autoplay: {related.get('title', related_url)}"}
                cached_data = None
            else:
                guild_player.current         = None
                guild_player._prefetch_entry = None
                guild_player._prefetch_data  = None
                return
        else:
            entry = guild_player.queue.popleft()
            # Use pre-fetched data if it matches the entry we just dequeued
            if guild_player._prefetch_entry is entry and guild_player._prefetch_data:
                cached_data = guild_player._prefetch_data
            else:
                cached_data = None
            guild_player._prefetch_entry = None
            guild_player._prefetch_data  = None

    guild_player.current_entry = entry

    try:
        source = await YTDLSource.from_query(
            entry["query"],
            loop=bot.loop,
            effect=guild_player.effect,
            volume=guild_player.volume,
            cached_data=cached_data,
        )
    except Exception as e:
        await interaction.channel.send(
            f"⚠️ Error loading `{entry.get('label', entry['query'])}`: `{e}`"
        )
        await play_next(interaction, guild_player)
        return

    guild_player.current         = source
    guild_player.play_start_time = time.time()
    guild_player.history.append({"query": source.url or entry["query"], "label": source.title})

    def after_playing(error):
        if error:
            print(f"Player error: {error}")
        asyncio.run_coroutine_threadsafe(
            play_next(interaction, guild_player), bot.loop
        )

    vc.play(source, after=after_playing)

    # Kick off prefetch for the next track in the background immediately —
    # by the time this song finishes, the next one's stream URL will be cached.
    if not guild_player.is_empty():
        asyncio.ensure_future(_prefetch_next(guild_player))

    embed = discord.Embed(
        title="▶️ Now Playing",
        description=f"[{source.title}]({source.url})",
        color=discord.Color.green(),
    )
    embed.add_field(name="Duration", value=format_duration(source.duration))
    loop_label = {"off": "Off", "song": "🔂 Song", "queue": "🔁 Queue"}[guild_player.loop_mode]
    embed.add_field(name="Loop", value=loop_label)
    embed.add_field(name="Effect", value=guild_player.effect.capitalize())
    if source.thumbnail:
        embed.set_thumbnail(url=source.thumbnail)
    await interaction.channel.send(embed=embed)

async def ensure_voice(interaction: discord.Interaction) -> discord.VoiceClient | None:
    """Join / move to user's channel. Returns VoiceClient or None on failure."""
    if not interaction.user.voice or not interaction.user.voice.channel:
        await interaction.followup.send("❌ You must be in a voice channel first.")
        return None
    vc_channel = interaction.user.voice.channel
    vc: discord.VoiceClient = interaction.guild.voice_client
    if vc is None:
        return await vc_channel.connect()
    if vc.channel != vc_channel:
        await vc.move_to(vc_channel)
    return vc

# ── Auto-disconnect Task ──────────────────────────────────────────────────────
@tasks.loop(seconds=30)
async def check_empty_channels():
    now = time.time()
    for guild in bot.guilds:
        vc: discord.VoiceClient = guild.voice_client
        if not vc:
            empty_since.pop(guild.id, None)
            continue

        humans = [m for m in vc.channel.members if not m.bot]
        gp     = get_guild_player(guild.id)

        if not humans:
            if guild.id not in empty_since:
                empty_since[guild.id] = now
            elif now - empty_since[guild.id] >= gp.auto_dc_sec:
                gp.queue.clear()
                gp.current = None
                await vc.disconnect()
                empty_since.pop(guild.id, None)
                print(f"Auto-disconnected from {guild.name}")
        else:
            empty_since.pop(guild.id, None)

# ── Events ────────────────────────────────────────────────────────────────────
@bot.event
async def on_ready():
    print(f"Logged in as {bot.user} (ID: {bot.user.id})")
    try:
        synced = await bot.tree.sync()
        print(f"Synced {len(synced)} slash command(s)")
    except Exception as e:
        print(f"Failed to sync commands: {e}")
    check_empty_channels.start()

@bot.event
async def on_voice_state_update(member, before, after):
    if member.bot:
        return
    for guild in bot.guilds:
        vc = guild.voice_client
        if vc and after.channel == vc.channel:
            empty_since.pop(guild.id, None)

# ══════════════════════════════════════════════════════════════════════════════
# SLASH COMMANDS
# ══════════════════════════════════════════════════════════════════════════════

# ── /connect ──────────────────────────────────────────────────────────────────
@bot.tree.command(name="connect", description="Connect the bot to your current voice channel")
async def connect(interaction: discord.Interaction):
    if not interaction.user.voice or not interaction.user.voice.channel:
        await interaction.response.send_message("❌ You must be in a voice channel first.")
        return
    vc_channel = interaction.user.voice.channel
    vc: discord.VoiceClient = interaction.guild.voice_client
    if vc and vc.channel == vc_channel:
        await interaction.response.send_message("✅ Already connected to your channel.")
    elif vc:
        await vc.move_to(vc_channel)
        await interaction.response.send_message(f"🔀 Moved to **{vc_channel.name}**.")
    else:
        await vc_channel.connect()
        await interaction.response.send_message(f"✅ Connected to **{vc_channel.name}**.")

# ── /play ─────────────────────────────────────────────────────────────────────
@bot.tree.command(name="play", description="Play a song — YouTube URL, search query, or Spotify URL")
@app_commands.describe(query="YouTube URL, search terms, or Spotify URL")
async def play(interaction: discord.Interaction, query: str):
    await interaction.response.defer()

    vc = await ensure_voice(interaction)
    if not vc:
        return

    guild_player = get_guild_player(interaction.guild.id)

    # ── Spotify playlist ──────────────────────────────────────────────────────
    if is_spotify_playlist(query):
        try:
            tracks = await asyncio.get_event_loop().run_in_executor(None, lambda: get_spotify_playlist_tracks(query))
        except Exception as e:
            await interaction.followup.send(f"⚠️ Failed to load Spotify playlist: `{e}`")
            return
        if not tracks:
            await interaction.followup.send("❌ Spotify playlist appears to be empty or private.")
            return
        for track in tracks:
            guild_player.queue.append({"query": track, "label": track})
        await interaction.followup.send(f"➕ Queued **{len(tracks)} tracks** from Spotify playlist.")
        if not vc.is_playing() and not vc.is_paused():
            await play_next(interaction, guild_player)
        return

    # ── Spotify album ─────────────────────────────────────────────────────────
    if is_spotify_album(query):
        try:
            tracks = await asyncio.get_event_loop().run_in_executor(None, lambda: get_spotify_album_tracks(query))
        except Exception as e:
            await interaction.followup.send(f"⚠️ Failed to load Spotify album: `{e}`")
            return
        if not tracks:
            await interaction.followup.send("❌ Spotify album appears to be empty.")
            return
        for track in tracks:
            guild_player.queue.append({"query": track, "label": track})
        await interaction.followup.send(f"➕ Queued **{len(tracks)} tracks** from Spotify album.")
        if not vc.is_playing() and not vc.is_paused():
            await play_next(interaction, guild_player)
        return

    # ── Spotify single track ──────────────────────────────────────────────────
    if is_spotify_track(query):
        try:
            query = await asyncio.get_event_loop().run_in_executor(None, lambda: get_spotify_track(query))
        except Exception as e:
            await interaction.followup.send(f"⚠️ Failed to load Spotify track: `{e}`")
            return

    # ── YouTube / search ──────────────────────────────────────────────────────
    if vc.is_playing() or vc.is_paused():
        # Resolve the title in the background so the queue message shows the
        # real video name rather than the raw search query the user typed.
        try:
            data  = await YTDLSource._resolve(query, bot.loop)
            title = data.get("title", query)
            url   = data.get("webpage_url", query)
        except Exception:
            # If resolution fails just fall back to the raw query as the label
            data, title, url = None, query, query

        entry = {"query": url if url != query else query, "label": title}
        guild_player.queue.append(entry)

        # Kick off a prefetch if this is the only thing in the queue so it's
        # ready to play the instant the current song finishes.
        if len(guild_player.queue) == 1:
            asyncio.ensure_future(_prefetch_next(guild_player))

        await interaction.followup.send(
            f"➕ Added to queue (position **{len(guild_player.queue)}**): `{title}`"
        )
        return

    try:
        source = await YTDLSource.from_query(
            query, loop=bot.loop, effect=guild_player.effect, volume=guild_player.volume
        )
    except Exception as e:
        await interaction.followup.send(f"⚠️ Couldn't load track: `{e}`")
        return

    guild_player.current          = source
    guild_player.current_entry    = {"query": source.url or query, "label": source.title}
    guild_player.play_start_time  = time.time()
    guild_player.history.append({"query": source.url or query, "label": source.title})

    def after_playing(error):
        if error:
            print(f"Player error: {error}")
        asyncio.run_coroutine_threadsafe(play_next(interaction, guild_player), bot.loop)

    vc.play(source, after=after_playing)

    embed = discord.Embed(
        title="▶️ Now Playing",
        description=f"[{source.title}]({source.url})",
        color=discord.Color.green(),
    )
    embed.add_field(name="Duration", value=format_duration(source.duration))
    embed.add_field(name="Effect", value=guild_player.effect.capitalize())
    if source.thumbnail:
        embed.set_thumbnail(url=source.thumbnail)
    await interaction.followup.send(embed=embed)

# ── /search ───────────────────────────────────────────────────────────────────
class SearchSelectMenu(discord.ui.Select):
    def __init__(self, results: list[dict], guild_player: GuildPlayer, interaction_ref: discord.Interaction):
        self.results      = results
        self.guild_player = guild_player
        self.iref         = interaction_ref
        options = [
            discord.SelectOption(
                label=r["title"][:100],
                description=format_duration(r["duration"]),
                value=str(i),
            )
            for i, r in enumerate(results)
        ]
        super().__init__(placeholder="Pick a song…", min_values=1, max_values=1, options=options)

    async def callback(self, interaction: discord.Interaction):
        idx   = int(self.values[0])
        entry = self.results[idx]
        gp    = self.guild_player
        vc: discord.VoiceClient = interaction.guild.voice_client

        if not vc:
            await interaction.response.send_message("❌ Not connected to voice.", ephemeral=True)
            return

        if vc.is_playing() or vc.is_paused():
            gp.queue.append({"query": entry["query"], "label": entry["title"]})
            await interaction.response.send_message(
                f"➕ Added to queue (position **{len(gp.queue)}**): `{entry['title']}`"
            )
        else:
            try:
                source = await YTDLSource.from_query(
                    entry["query"], loop=interaction.client.loop,
                    effect=gp.effect, volume=gp.volume,
                )
            except Exception as e:
                await interaction.response.send_message(f"⚠️ Couldn't load: `{e}`")
                return

            gp.current         = source
            gp.current_entry   = {"query": entry["query"], "label": entry["title"]}
            gp.play_start_time = time.time()
            gp.history.append({"query": source.url, "label": source.title})

            def after_playing(error):
                asyncio.run_coroutine_threadsafe(
                    play_next(self.iref, gp), interaction.client.loop
                )

            vc.play(source, after=after_playing)

            embed = discord.Embed(
                title="▶️ Now Playing",
                description=f"[{source.title}]({source.url})",
                color=discord.Color.green(),
            )
            embed.add_field(name="Duration", value=format_duration(source.duration))
            if source.thumbnail:
                embed.set_thumbnail(url=source.thumbnail)
            await interaction.response.send_message(embed=embed)

        self.view.stop()

class SearchView(discord.ui.View):
    def __init__(self, results, guild_player, interaction_ref):
        super().__init__(timeout=30)
        self.add_item(SearchSelectMenu(results, guild_player, interaction_ref))

@bot.tree.command(name="search", description="Search YouTube and pick a result to play")
@app_commands.describe(query="Search query")
async def search(interaction: discord.Interaction, query: str):
    await interaction.response.defer()

    vc = await ensure_voice(interaction)
    if not vc:
        return

    try:
        results = await YTDLSource.search(query, loop=bot.loop)
    except Exception as e:
        await interaction.followup.send(f"⚠️ Search failed: `{e}`")
        return

    if not results:
        await interaction.followup.send("❌ No results found.")
        return

    guild_player = get_guild_player(interaction.guild.id)
    view         = SearchView(results, guild_player, interaction)

    lines = [f"`{i+1}.` **{r['title']}** `{format_duration(r['duration'])}`" for i, r in enumerate(results)]
    embed = discord.Embed(
        title=f"🔍 Results for: {query}",
        description="\n".join(lines),
        color=discord.Color.blurple(),
    )
    await interaction.followup.send(embed=embed, view=view)

# ── /pause ────────────────────────────────────────────────────────────────────
@bot.tree.command(name="pause", description="Pause playback")
async def pause(interaction: discord.Interaction):
    vc: discord.VoiceClient = interaction.guild.voice_client
    if vc and vc.is_playing():
        vc.pause()
        await interaction.response.send_message("⏸️ Paused.")
    else:
        await interaction.response.send_message("❌ Nothing is playing.")

# ── /resume ───────────────────────────────────────────────────────────────────
@bot.tree.command(name="resume", description="Resume playback")
async def resume(interaction: discord.Interaction):
    vc: discord.VoiceClient = interaction.guild.voice_client
    if vc and vc.is_paused():
        vc.resume()
        await interaction.response.send_message("▶️ Resumed.")
    else:
        await interaction.response.send_message("❌ Nothing is paused.")

# ── /skip ─────────────────────────────────────────────────────────────────────
@bot.tree.command(name="skip", description="Skip the current song")
async def skip(interaction: discord.Interaction):
    vc: discord.VoiceClient = interaction.guild.voice_client
    if vc and (vc.is_playing() or vc.is_paused()):
        vc.stop()
        await interaction.response.send_message("⏭️ Skipped.")
    else:
        await interaction.response.send_message("❌ Nothing to skip.")

# ── /stop ─────────────────────────────────────────────────────────────────────
@bot.tree.command(name="stop", description="Stop playback and clear the queue")
async def stop(interaction: discord.Interaction):
    vc: discord.VoiceClient = interaction.guild.voice_client
    gp = get_guild_player(interaction.guild.id)
    gp.queue.clear()
    gp.current      = None
    gp.loop_mode    = LoopMode.OFF
    if vc:
        vc.stop()
    await interaction.response.send_message("⏹️ Stopped and queue cleared.")

# ── /leave ────────────────────────────────────────────────────────────────────
@bot.tree.command(name="leave", description="Disconnect the bot from voice")
async def leave(interaction: discord.Interaction):
    vc: discord.VoiceClient = interaction.guild.voice_client
    gp = get_guild_player(interaction.guild.id)
    gp.queue.clear()
    gp.current = None
    empty_since.pop(interaction.guild.id, None)
    if vc:
        await vc.disconnect()
        await interaction.response.send_message("👋 Disconnected.")
    else:
        await interaction.response.send_message("❌ Not in a voice channel.")

# ── /queue ────────────────────────────────────────────────────────────────────
@bot.tree.command(name="queue", description="Show the current song queue")
@app_commands.describe(page="Page number (default 1)")
async def show_queue(interaction: discord.Interaction, page: int = 1):
    gp = get_guild_player(interaction.guild.id)
    if not gp.current and gp.is_empty():
        await interaction.response.send_message("📭 The queue is empty.")
        return

    queue_list = list(gp.queue)
    total_pages = max(1, (len(queue_list) + QUEUE_PAGE_SIZE - 1) // QUEUE_PAGE_SIZE)
    page = max(1, min(page, total_pages))

    start = (page - 1) * QUEUE_PAGE_SIZE
    end   = start + QUEUE_PAGE_SIZE
    slice_ = queue_list[start:end]

    lines = []
    if page == 1 and gp.current:
        lines.append(f"**▶️ Now playing:** {gp.current.title}")
    for i, entry in enumerate(slice_, start + 1):
        lines.append(f"`{i}.` {entry.get('label', entry['query'])}")

    loop_label = {"off": "Off", "song": "🔂 Song", "queue": "🔁 Queue"}[gp.loop_mode]
    embed = discord.Embed(
        title="🎵 Queue",
        description="\n".join(lines) or "Empty",
        color=discord.Color.blurple(),
    )
    embed.set_footer(
        text=f"Page {page}/{total_pages} · {len(gp.queue)} song(s) remaining · Loop: {loop_label}"
    )
    await interaction.response.send_message(embed=embed)

# ── /nowplaying ───────────────────────────────────────────────────────────────
@bot.tree.command(name="nowplaying", description="Show the currently playing song with progress")
async def nowplaying(interaction: discord.Interaction):
    gp = get_guild_player(interaction.guild.id)
    if not gp.current:
        await interaction.response.send_message("❌ Nothing is playing.")
        return

    src     = gp.current
    elapsed = int(time.time() - gp.play_start_time) if gp.play_start_time else 0
    elapsed = min(elapsed, src.duration or elapsed)

    embed = discord.Embed(
        title="🎵 Now Playing",
        description=f"[{src.title}]({src.url})",
        color=discord.Color.green(),
    )
    if src.duration:
        embed.add_field(name="Progress", value=progress_bar(elapsed, src.duration), inline=False)
    embed.add_field(name="Duration", value=format_duration(src.duration))
    loop_label = {"off": "Off", "song": "🔂 Song", "queue": "🔁 Queue"}[gp.loop_mode]
    embed.add_field(name="Loop", value=loop_label)
    embed.add_field(name="Effect", value=gp.effect.capitalize())
    embed.add_field(name="Autoplay", value="On" if gp.autoplay else "Off")
    if src.thumbnail:
        embed.set_thumbnail(url=src.thumbnail)
    await interaction.response.send_message(embed=embed)

# ── /volume ───────────────────────────────────────────────────────────────────
@bot.tree.command(name="volume", description="Set volume (0–100)")
@app_commands.describe(level="Volume level from 0 to 100")
async def volume(interaction: discord.Interaction, level: int):
    if not 0 <= level <= 100:
        await interaction.response.send_message("❌ Volume must be between 0 and 100.")
        return
    gp = get_guild_player(interaction.guild.id)
    gp.volume = level / 100
    # Volume is applied inside FFmpeg's filter chain, so we can't hot-patch
    # a running stream. It takes effect on the next track automatically.
    # If you need immediate effect, use /seek 0 to restart the current song.
    gp.save_settings()
    await interaction.response.send_message(f"🔊 Volume set to **{level}%** (takes effect on next track — use `/seek 0` to apply now)")

# ── /shuffle ──────────────────────────────────────────────────────────────────
@bot.tree.command(name="shuffle", description="Shuffle the queue")
async def shuffle(interaction: discord.Interaction):
    gp = get_guild_player(interaction.guild.id)
    if gp.is_empty():
        await interaction.response.send_message("❌ The queue is empty.")
        return
    import random
    queue_list = list(gp.queue)
    random.shuffle(queue_list)
    gp.queue = deque(queue_list)
    await interaction.response.send_message(f"🔀 Shuffled **{len(gp.queue)}** songs.")

# ── /loop ─────────────────────────────────────────────────────────────────────
@bot.tree.command(name="loop", description="Set loop mode: off / song / queue")
@app_commands.describe(mode="Loop mode")
@app_commands.choices(mode=[
    app_commands.Choice(name="Off",   value="off"),
    app_commands.Choice(name="Song",  value="song"),
    app_commands.Choice(name="Queue", value="queue"),
])
async def loop(interaction: discord.Interaction, mode: str):
    gp           = get_guild_player(interaction.guild.id)
    gp.loop_mode = mode
    icons = {"off": "➡️", "song": "🔂", "queue": "🔁"}
    await interaction.response.send_message(f"{icons[mode]} Loop mode set to **{mode}**.")

# ── /remove ───────────────────────────────────────────────────────────────────
@bot.tree.command(name="remove", description="Remove a song from the queue by position")
@app_commands.describe(position="Position in the queue (1 = next up)")
async def remove(interaction: discord.Interaction, position: int):
    gp = get_guild_player(interaction.guild.id)
    if position < 1 or position > len(gp.queue):
        await interaction.response.send_message(f"❌ Invalid position. Queue has **{len(gp.queue)}** song(s).")
        return
    queue_list = list(gp.queue)
    removed    = queue_list.pop(position - 1)
    gp.queue   = deque(queue_list)
    await interaction.response.send_message(f"🗑️ Removed: `{removed.get('label', removed['query'])}`")

# ── /move ─────────────────────────────────────────────────────────────────────
@bot.tree.command(name="move", description="Move a song to a different queue position")
@app_commands.describe(from_pos="Current position", to_pos="Target position")
async def move(interaction: discord.Interaction, from_pos: int, to_pos: int):
    gp = get_guild_player(interaction.guild.id)
    n  = len(gp.queue)
    if not (1 <= from_pos <= n) or not (1 <= to_pos <= n):
        await interaction.response.send_message(f"❌ Positions must be between 1 and {n}.")
        return
    queue_list = list(gp.queue)
    song       = queue_list.pop(from_pos - 1)
    queue_list.insert(to_pos - 1, song)
    gp.queue   = deque(queue_list)
    await interaction.response.send_message(
        f"↕️ Moved **{song.get('label', song['query'])}** to position **{to_pos}**."
    )

# ── /jump ─────────────────────────────────────────────────────────────────────
@bot.tree.command(name="jump", description="Jump to a specific position in the queue")
@app_commands.describe(position="Position to jump to")
async def jump(interaction: discord.Interaction, position: int):
    await interaction.response.defer()
    gp = get_guild_player(interaction.guild.id)
    if position < 1 or position > len(gp.queue):
        await interaction.followup.send(f"❌ Invalid position. Queue has **{len(gp.queue)}** song(s).")
        return
    # Drop everything before the target
    queue_list = list(gp.queue)
    gp.queue   = deque(queue_list[position - 1:])
    vc: discord.VoiceClient = interaction.guild.voice_client
    if vc:
        vc.stop()  # triggers after_playing → play_next
    await interaction.followup.send(f"⏩ Jumping to position **{position}**.")

# ── /seek ─────────────────────────────────────────────────────────────────────
@bot.tree.command(name="seek", description="Seek to a timestamp in the current song (e.g. 1:30)")
@app_commands.describe(timestamp="Timestamp in m:ss or h:mm:ss format")
async def seek(interaction: discord.Interaction, timestamp: str):
    await interaction.response.defer()
    gp = get_guild_player(interaction.guild.id)
    if not gp.current or not gp.current_entry:
        await interaction.followup.send("❌ Nothing is playing.")
        return

    seek_sec = parse_time(timestamp)
    if seek_sec < 0:
        await interaction.followup.send("❌ Invalid timestamp. Use `m:ss` or `h:mm:ss`.")
        return

    vc: discord.VoiceClient = interaction.guild.voice_client
    if not vc:
        await interaction.followup.send("❌ Not connected.")
        return

    entry = gp.current_entry
    try:
        # Pass the current source's data as cached_data — seek just needs a
        # different -ss flag on the same stream URL, no yt-dlp round-trip needed
        # as long as the cached URL hasn't expired (~4 h window).
        cached_data = _cache_get(gp.current.url) if gp.current else None
        source = await YTDLSource.from_query(
            entry["query"],
            loop=bot.loop,
            seek_seconds=seek_sec,
            effect=gp.effect,
            volume=gp.volume,
            cached_data=cached_data["data"] if cached_data else None,
        )
    except Exception as e:
        await interaction.followup.send(f"⚠️ Seek failed: `{e}`")
        return

    # Set the flag BEFORE calling vc.stop() so that the after_playing callback
    # from the old source fires play_next, sees _seeking=True, and returns
    # immediately instead of racing against our new vc.play() call below.
    gp._seeking         = True
    gp.current          = source
    gp.play_start_time  = time.time() - seek_sec
    # current_entry stays the same — we're still on the same song

    def after_playing(error):
        asyncio.run_coroutine_threadsafe(play_next(interaction, gp), bot.loop)

    vc.stop()                        # triggers old after_playing → play_next → no-ops
    vc.play(source, after=after_playing)
    gp._seeking = False              # clear flag so the NEW after_playing works normally

    await interaction.followup.send(f"⏩ Seeked to **{format_duration(seek_sec)}**.")

# ── /effect ───────────────────────────────────────────────────────────────────
@bot.tree.command(name="effect", description="Apply an audio effect to playback")
@app_commands.describe(name="Effect to apply")
@app_commands.choices(name=[
    app_commands.Choice(name="None",       value="none"),
    app_commands.Choice(name="Bass Boost", value="bassboost"),
    app_commands.Choice(name="Nightcore",  value="nightcore"),
    app_commands.Choice(name="Vaporwave",  value="vaporwave"),
    app_commands.Choice(name="Speed",      value="speed"),
])
async def effect(interaction: discord.Interaction, name: str):
    await interaction.response.defer()
    gp        = get_guild_player(interaction.guild.id)
    gp.effect = name

    vc: discord.VoiceClient = interaction.guild.voice_client
    # Re-stream current song with new effect if something is playing
    if vc and (vc.is_playing() or vc.is_paused()) and gp.current_entry:
        elapsed  = int(time.time() - gp.play_start_time) if gp.play_start_time else 0
        entry    = gp.current_entry
        try:
            cached_data = _cache_get(gp.current.url) if gp.current else None
            source = await YTDLSource.from_query(
                entry["query"],
                loop=bot.loop,
                seek_seconds=elapsed,
                effect=name,
                volume=gp.volume,
                cached_data=cached_data["data"] if cached_data else None,
            )
        except Exception as e:
            await interaction.followup.send(f"⚠️ Couldn't apply effect: `{e}`")
            return

        gp.current         = source
        gp.play_start_time = time.time() - elapsed

        def after_playing(error):
            asyncio.run_coroutine_threadsafe(play_next(interaction, gp), bot.loop)

        gp._seeking = True
        vc.stop()
        vc.play(source, after=after_playing)
        gp._seeking = False

    await interaction.followup.send(f"🎛️ Effect set to **{name.replace('none','None').capitalize()}**.")

# ── /autoplay ─────────────────────────────────────────────────────────────────
@bot.tree.command(name="autoplay", description="Toggle autoplay (plays related video when queue empties)")
async def autoplay(interaction: discord.Interaction):
    gp           = get_guild_player(interaction.guild.id)
    gp.autoplay  = not gp.autoplay
    state        = "enabled 🟢" if gp.autoplay else "disabled 🔴"
    await interaction.response.send_message(f"🤖 Autoplay **{state}**.")

# ── /history ──────────────────────────────────────────────────────────────────
class HistorySelectMenu(discord.ui.Select):
    def __init__(self, items: list[dict], gp: GuildPlayer, iref: discord.Interaction):
        self.items = items
        self.gp    = gp
        self.iref  = iref
        options    = [
            discord.SelectOption(label=item["label"][:100], value=str(i))
            for i, item in enumerate(items)
        ]
        super().__init__(placeholder="Re-queue a song…", min_values=1, max_values=1, options=options)

    async def callback(self, interaction: discord.Interaction):
        idx   = int(self.values[0])
        entry = self.items[idx]
        self.gp.queue.append({"query": entry["query"], "label": entry["label"]})
        await interaction.response.send_message(
            f"➕ Added to queue: `{entry['label']}`"
        )
        vc: discord.VoiceClient = interaction.guild.voice_client
        if vc and not vc.is_playing() and not vc.is_paused():
            await play_next(self.iref, self.gp)
        self.view.stop()

class HistoryView(discord.ui.View):
    def __init__(self, items, gp, iref):
        super().__init__(timeout=30)
        self.add_item(HistorySelectMenu(items, gp, iref))

@bot.tree.command(name="history", description="View and re-queue recently played songs")
async def history(interaction: discord.Interaction):
    gp = get_guild_player(interaction.guild.id)
    if not gp.history:
        await interaction.response.send_message("📭 No history yet.")
        return

    items  = list(reversed(gp.history))  # most recent first
    lines  = [f"`{i+1}.` {item['label']}" for i, item in enumerate(items)]
    embed  = discord.Embed(
        title="📜 History",
        description="\n".join(lines[:20]),
        color=discord.Color.blurple(),
    )
    view = HistoryView(items, gp, interaction)
    await interaction.response.send_message(embed=embed, view=view)

# ── /playlist ─────────────────────────────────────────────────────────────────
playlist_group = app_commands.Group(name="playlist", description="Saved playlist commands")

@playlist_group.command(name="save", description="Save the current queue as a named playlist")
@app_commands.describe(name="Playlist name")
async def playlist_save(interaction: discord.Interaction, name: str):
    gp = get_guild_player(interaction.guild.id)
    if gp.is_empty():
        await interaction.response.send_message("❌ The queue is empty — nothing to save.")
        return
    tracks = json.dumps(list(gp.queue))
    with db_connect() as con:
        con.execute("""
            INSERT INTO playlists (guild_id, name, tracks) VALUES (?, ?, ?)
            ON CONFLICT(guild_id, name) DO UPDATE SET tracks=excluded.tracks
        """, (interaction.guild.id, name, tracks))
    await interaction.response.send_message(f"💾 Saved **{len(gp.queue)}** songs as playlist `{name}`.")

@playlist_group.command(name="load", description="Load a saved playlist into the queue")
@app_commands.describe(name="Playlist name")
async def playlist_load(interaction: discord.Interaction, name: str):
    await interaction.response.defer()
    vc = await ensure_voice(interaction)
    if not vc:
        return
    with db_connect() as con:
        row = con.execute(
            "SELECT tracks FROM playlists WHERE guild_id=? AND name=?",
            (interaction.guild.id, name),
        ).fetchone()
    if not row:
        await interaction.followup.send(f"❌ No playlist named `{name}`.")
        return
    tracks = json.loads(row["tracks"])
    gp     = get_guild_player(interaction.guild.id)
    for t in tracks:
        gp.queue.append(t)
    await interaction.followup.send(f"📂 Loaded **{len(tracks)}** songs from playlist `{name}`.")
    if not vc.is_playing() and not vc.is_paused():
        await play_next(interaction, gp)

@playlist_group.command(name="list", description="List all saved playlists for this server")
async def playlist_list(interaction: discord.Interaction):
    with db_connect() as con:
        rows = con.execute(
            "SELECT name, tracks FROM playlists WHERE guild_id=?", (interaction.guild.id,)
        ).fetchall()
    if not rows:
        await interaction.response.send_message("📭 No saved playlists.")
        return
    lines = [f"`{r['name']}` — {len(json.loads(r['tracks']))} songs" for r in rows]
    embed = discord.Embed(
        title="💽 Saved Playlists",
        description="\n".join(lines),
        color=discord.Color.blurple(),
    )
    await interaction.response.send_message(embed=embed)

@playlist_group.command(name="delete", description="Delete a saved playlist")
@app_commands.describe(name="Playlist name")
async def playlist_delete(interaction: discord.Interaction, name: str):
    with db_connect() as con:
        cur = con.execute(
            "DELETE FROM playlists WHERE guild_id=? AND name=?", (interaction.guild.id, name)
        )
    if cur.rowcount:
        await interaction.response.send_message(f"🗑️ Deleted playlist `{name}`.")
    else:
        await interaction.response.send_message(f"❌ No playlist named `{name}`.")

bot.tree.add_command(playlist_group)

# ── /settings ─────────────────────────────────────────────────────────────────
@bot.tree.command(name="settings", description="View or change bot settings for this server")
@app_commands.describe(
    volume="Default volume (0–100)",
    auto_disconnect="Auto-disconnect timeout in minutes (0 = never)",
)
async def settings(
    interaction: discord.Interaction,
    volume: int | None = None,
    auto_disconnect: int | None = None,
):
    gp = get_guild_player(interaction.guild.id)

    changed = False
    if volume is not None:
        if not 0 <= volume <= 100:
            await interaction.response.send_message("❌ Volume must be 0–100.")
            return
        gp.volume = volume / 100
        changed = True

    if auto_disconnect is not None:
        gp.auto_dc_sec = auto_disconnect * 60
        changed = True

    if changed:
        gp.save_settings()

    embed = discord.Embed(title="⚙️ Server Settings", color=discord.Color.gold())
    embed.add_field(name="Default Volume",       value=f"{int(gp.volume * 100)}%")
    embed.add_field(name="Auto-disconnect",      value=f"{gp.auto_dc_sec // 60} min" if gp.auto_dc_sec else "Off")
    embed.add_field(name="Loop Mode",            value=gp.loop_mode.capitalize())
    embed.add_field(name="Effect",               value=gp.effect.capitalize())
    embed.add_field(name="Autoplay",             value="On" if gp.autoplay else "Off")
    await interaction.response.send_message(embed=embed)

# ── Run ───────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    bot.run(TOKEN)