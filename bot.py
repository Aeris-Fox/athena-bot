import asyncio
import hashlib
import json
import os
import re
import struct
import zipfile
from pathlib import Path
import aiohttp
import discord
from discord import app_commands
from discord.ext import tasks
from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer

TOKEN = os.environ["DISCORD_TOKEN"]
UPLOAD_CHANNEL_ID = int(os.environ["UPLOAD_CHANNEL_ID"])
CHANGELOG_CHANNEL_ID = int(os.environ["CHANGELOG_CHANNEL_ID"])
CHAT_CHANNEL_ID = int(os.environ["CHAT_CHANNEL_ID"])

RCON_HOST = os.environ.get("RCON_HOST", "minecraft")
RCON_PORT = int(os.environ.get("RCON_PORT", "25575"))
RCON_PASSWORD = os.environ.get("RCON_PASSWORD", "")
MC_LOG_PATH = Path(os.environ.get("MC_LOG_PATH", "/data/logs/latest.log"))

MRPACK_PATH = Path(os.environ["MRPACK_PATH"]).resolve()
STATE_PATH = Path(os.environ.get("STATE_PATH", "/state/last_manifest.json"))

DEFAULT_PACK_NAME = "Lexie's Create+ Experimental"
PING_ROLE_NAME = "Minecraft"
MODRINTH_API = "https://api.modrinth.com/v2"
USER_AGENT = "AthenaChangelogBot/1.0"

ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*m")
LOG_PREFIX_RE = r"^\[[^\]]+\]\s+\[[^\]]+/INFO\](?:\s+\[[^\]]*\])?:\s+"

CHAT_LINE_RE = re.compile(rf"{LOG_PREFIX_RE}<([^>]+)>\s+(.*)$")
JOIN_LINE_RE = re.compile(rf"{LOG_PREFIX_RE}([^\s]+)\s+joined the game\s*$")
LEAVE_LINE_RE = re.compile(rf"{LOG_PREFIX_RE}([^\s]+)\s+left the game\s*$")


class RconClient:
    """Minimal async Source/Minecraft RCON client."""

    SERVERDATA_AUTH = 3
    SERVERDATA_EXECCOMMAND = 2

    def __init__(self, host: str, port: int, password: str):
        self.host = host
        self.port = port
        self.password = password
        self._lock = asyncio.Lock()
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._req_id = 1

    async def _close(self):
        if self._writer:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass
        self._reader = None
        self._writer = None

    async def _send_packet(self, pkt_type: int, payload: str) -> tuple[int, str]:
        assert self._reader is not None and self._writer is not None
        req_id = self._req_id
        self._req_id = (self._req_id % 1_000_000) + 1
        body = struct.pack("<ii", req_id, pkt_type) + payload.encode("utf-8") + b"\x00\x00"
        self._writer.write(struct.pack("<i", len(body)) + body)
        await self._writer.drain()

        len_bytes = await self._reader.readexactly(4)
        (pkt_len,) = struct.unpack("<i", len_bytes)
        data = await self._reader.readexactly(pkt_len)
        resp_id, resp_type = struct.unpack("<ii", data[:8])
        text = data[8:-2].decode("utf-8", errors="replace")
        return resp_id, text

    async def _ensure_connected(self):
        if self._writer and not self._writer.is_closing():
            return
        self._reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port), timeout=5.0
        )
        auth_id, _ = await self._send_packet(self.SERVERDATA_AUTH, self.password)
        if auth_id == -1:
            await self._close()
            raise PermissionError("RCON authentication failed")

    async def send_command(self, command: str) -> str:
        if not self.password:
            raise RuntimeError("RCON_PASSWORD is not set")
        async with self._lock:
            for attempt in range(2):
                try:
                    await self._ensure_connected()
                    _, response = await self._send_packet(self.SERVERDATA_EXECCOMMAND, command)
                    return response
                except Exception:
                    await self._close()
                    if attempt == 1:
                        raise
        return ""


def build_tellraw_command(author_name: str, content: str) -> str:
    """Build a Minecraft /tellraw @a JSON command for a Discord message."""
    clean_author = author_name[:32]
    clean_msg = content[:240]
    components = [
        {"text": "[Discord] ", "color": "blue", "bold": True},
        {"text": f"{clean_author}: ", "color": "aqua"},
        {"text": clean_msg, "color": "white"},
    ]
    return f"tellraw @a {json.dumps(components, ensure_ascii=False)}"


def get_file_signature(path: Path) -> tuple[str, int]:
    """Return (sha256_hex, mtime_ns) to deduplicate repeated filesystem events."""
    stat = path.stat()
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest(), stat.st_mtime_ns


def read_pack_snapshot(mrpack_path: Path) -> dict:
    """Extract modrinth.index.json and override file hashes from a .mrpack zip."""
    with zipfile.ZipFile(mrpack_path, "r") as zf:
        if "modrinth.index.json" not in zf.namelist():
            raise ValueError("Archive does not contain modrinth.index.json")

        index = json.loads(zf.read("modrinth.index.json").decode("utf-8"))

        overrides = {}
        for info in zf.infolist():
            if info.is_dir():
                continue
            if info.filename.startswith(("overrides/", "client-overrides/", "server-overrides/")):
                overrides[info.filename] = hashlib.sha256(zf.read(info.filename)).hexdigest()

    files = {}
    for entry in index.get("files", []):
        path = entry["path"]
        hashes = entry.get("hashes", {})
        files[path] = {
            "hash": hashes.get("sha512") or hashes.get("sha1"),
            "sha512": hashes.get("sha512"),
            "env": entry.get("env", {}),
            "downloads": entry.get("downloads", []),
        }

    return {
        "name": index.get("name", DEFAULT_PACK_NAME),
        "versionId": index.get("versionId", "unknown"),
        "dependencies": index.get("dependencies", {}),
        "files": files,
        "overrides": overrides,
    }


def fallback_parse_filename(file_path: str) -> tuple[str, str]:
    """Best-effort (display_name, version) parser for non-Modrinth files."""
    stem = Path(file_path).stem
    cleaned = re.sub(r"-(?:neoforge|fabric|forge|quilt)(?=-|$)", "", stem, flags=re.IGNORECASE)
    match = re.match(r"^([a-zA-Z0-9_.'+\s-]+?)[-_]+(\d[\w.+~-]*)$", cleaned)
    if match:
        raw_name, ver = match.group(1), match.group(2)
        title = raw_name.replace("-", " ").replace("_", " ").strip().title()
        return title, ver
    return stem, "unknown"


async def resolve_modrinth_metadata(sha512_list: list[str]) -> dict[str, tuple[str, str]]:
    """Map sha512 -> (Project Title, Version Number) via Modrinth's batch API."""
    hashes = [h for h in set(sha512_list) if h]
    if not hashes:
        return {}

    headers = {"User-Agent": USER_AGENT, "Content-Type": "application/json"}
    resolved: dict[str, tuple[str, str]] = {}

    try:
        async with aiohttp.ClientSession(headers=headers) as session:
            async with session.post(
                f"{MODRINTH_API}/version_files",
                json={"hashes": hashes, "algorithm": "sha512"},
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status != 200:
                    return {}
                version_map = await resp.json()

            project_ids = list({info["project_id"] for info in version_map.values() if "project_id" in info})
            project_titles: dict[str, str] = {}

            if project_ids:
                ids_param = json.dumps(project_ids)
                async with session.get(
                    f"{MODRINTH_API}/projects",
                    params={"ids": ids_param},
                    timeout=aiohttp.ClientTimeout(total=15),
                ) as proj_resp:
                    if proj_resp.status == 200:
                        projects = await proj_resp.json()
                        project_titles = {p["id"]: p["title"] for p in projects}

            for file_hash, ver_info in version_map.items():
                proj_id = ver_info.get("project_id", "")
                title = project_titles.get(proj_id) or ver_info.get("name") or "Unknown Mod"
                version_number = ver_info.get("version_number") or "unknown"
                resolved[file_hash] = (title, version_number)
    except Exception:
        return {}

    return resolved


async def build_changelog(old: dict, new: dict, role_mention: str, extra_note: str | None = None) -> str:
    old_files = old.get("files", {})
    new_files = new.get("files", {})

    added = sorted(set(new_files) - set(old_files))
    removed = sorted(set(old_files) - set(new_files))
    updated = sorted(
        p for p in (set(old_files) & set(new_files))
        if old_files[p]["hash"] != new_files[p]["hash"]
    )

    old_deps = old.get("dependencies", {})
    new_deps = new.get("dependencies", {})
    dep_changes = [
        (key, old_deps.get(key, "none"), new_deps.get(key, "none"))
        for key in sorted(set(old_deps) | set(new_deps))
        if old_deps.get(key) != new_deps.get(key)
    ]

    old_ov = old.get("overrides", {})
    new_ov = new.get("overrides", {})
    ov_added = sorted(set(new_ov) - set(old_ov))
    ov_removed = sorted(set(old_ov) - set(new_ov))
    ov_updated = sorted(p for p in (set(old_ov) & set(new_ov)) if old_ov[p] != new_ov[p])

    has_changes = any([added, updated, removed, dep_changes, ov_added, ov_updated, ov_removed])

    hashes_to_lookup = (
        [new_files[p].get("sha512") for p in added]
        + [new_files[p].get("sha512") for p in updated]
        + [old_files[p].get("sha512") for p in removed]
    )
    meta = await resolve_modrinth_metadata(hashes_to_lookup)

    def get_name_and_version(file_entry: dict, file_path: str) -> tuple[str, str]:
        sha512 = file_entry.get("sha512")
        if sha512 and sha512 in meta:
            return meta[sha512]
        return fallback_parse_filename(file_path)

    pack_title = new.get("name", DEFAULT_PACK_NAME)
    raw_ver = str(new.get("versionId", "")).lstrip("vV")
    version_suffix = f" v{raw_ver}" if raw_ver and raw_ver.lower() != "unknown" else ""

    lines = [
        f"# {pack_title}{version_suffix}",
        "",
        "## Patch Notes",
    ]

    if extra_note:
        lines.append(f"- {extra_note}")

    if not has_changes and not extra_note:
        lines.append("- No changes detected")

    for key, old_d, new_d in dep_changes:
        label = "NeoForge" if key == "neoforge" else ("Minecraft" if key == "minecraft" else key)
        lines.append(f"- Updated *{label}* to version `{new_d}`")

    for p in added:
        title, ver = get_name_and_version(new_files[p], p)
        lines.append(f"- Added *{title}* version `{ver}`")

    for p in updated:
        title, ver = get_name_and_version(new_files[p], p)
        lines.append(f"- Updated *{title}* to version `{ver}`")

    for p in removed:
        title, _ = get_name_and_version(old_files[p], p)
        lines.append(f"- Removed *{title}*")

    for p in ov_added:
        lines.append(f"- Added config `{p}`")
    for p in ov_updated:
        lines.append(f"- Updated config `{p}`")
    for p in ov_removed:
        lines.append(f"- Removed config `{p}`")

    lines.append(role_mention)
    return "\n".join(lines)


def split_discord_messages(text: str, limit: int = 1900) -> list[str]:
    chunks, current = [], ""
    for line in text.splitlines(keepends=True):
        if len(current) + len(line) > limit:
            chunks.append(current.rstrip("\n"))
            current = line
        else:
            current += line
    if current:
        chunks.append(current.rstrip("\n"))
    return chunks


class MrpackHandler(FileSystemEventHandler):
    def __init__(self, loop: asyncio.AbstractEventLoop, bot: "AthenaBot"):
        self.loop = loop
        self.bot = bot

    def on_any_event(self, event):
        if event.is_directory or self.bot.ignore_fs_events:
            return
        src_name = Path(event.src_path).name
        dest_name = Path(event.dest_path).name if hasattr(event, "dest_path") and event.dest_path else ""
        if MRPACK_PATH.name in (src_name, dest_name):
            self.loop.call_soon_threadsafe(self.bot.pack_changed.set)


class AthenaBot(discord.Client):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True
        super().__init__(
            intents=intents,
            allowed_mentions=discord.AllowedMentions(roles=True, users=False, everyone=False),
        )
        self.tree = app_commands.CommandTree(self)
        self.pack_changed = asyncio.Event()
        self.process_lock = asyncio.Lock()
        self.ignore_fs_events = False
        self.last_processed_sig: tuple[str, int] | None = None
        self.observer = Observer()
        self.rcon = RconClient(RCON_HOST, RCON_PORT, RCON_PASSWORD)
        self._log_offset: int | None = None
        self._log_inode: int | None = None

    def _register_commands(self):
        @self.tree.command(
            name="rcon",
            description="Run a Minecraft server command via RCON (Server Admins only)",
        )
        @app_commands.describe(command="The server command to execute, without a leading slash")
        @app_commands.guild_only()
        @app_commands.checks.has_permissions(administrator=True)
        async def rcon_slash(interaction: discord.Interaction, command: str):
            member = interaction.user if isinstance(interaction.user, discord.Member) else None
            if interaction.guild is None or member is None or not member.guild_permissions.administrator:
                await interaction.response.send_message(
                    "⛔ Only server administrators can run RCON commands.",
                    ephemeral=True,
                )
                return

            cmd = command.strip().lstrip("/")
            if not cmd:
                await interaction.response.send_message(
                    "❌ Please provide a command to execute.",
                    ephemeral=True,
                )
                return

            await interaction.response.defer(ephemeral=True)
            print(f"[RCON AUDIT] {member} ({member.id}) ran: {cmd}")

            try:
                output = await self.rcon.send_command(cmd)
            except Exception as exc:
                await interaction.followup.send(f"❌ RCON error: `{exc}`", ephemeral=True)
                return

            clean_output = output.strip() or "(no output returned)"
            if len(clean_output) > 1850:
                clean_output = clean_output[:1850] + "\n…(truncated)"

            await interaction.followup.send(
                f"**Command:** `{cmd}`\n```text\n{clean_output}\n```",
                ephemeral=True,
            )

        @self.tree.error
        async def on_tree_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
            if isinstance(error, app_commands.MissingPermissions):
                msg = "⛔ You must be a **Server Administrator** to use this command."
            else:
                msg = f"❌ Command error: `{error}`"
            if interaction.response.is_done():
                await interaction.followup.send(msg, ephemeral=True)
            else:
                await interaction.response.send_message(msg, ephemeral=True)

    async def setup_hook(self):
        STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        MRPACK_PATH.parent.mkdir(parents=True, exist_ok=True)

        if MRPACK_PATH.exists():
            self.last_processed_sig = get_file_signature(MRPACK_PATH)
            if not STATE_PATH.exists():
                snapshot = read_pack_snapshot(MRPACK_PATH)
                STATE_PATH.write_text(json.dumps(snapshot, indent=2))

        self._register_commands()
        await self.tree.sync()

        handler = MrpackHandler(asyncio.get_running_loop(), self)
        self.observer.schedule(handler, str(MRPACK_PATH.parent), recursive=False)
        self.observer.start()
        self.watch_pack_loop.start()
        self.tail_minecraft_log.start()

    async def on_ready(self):
        activity = discord.CustomActivity(name="Eclipse Corporation AI Construct ATH-001")
        await self.change_presence(status=discord.Status.online, activity=activity)
        print(f"Logged in as {self.user} (ID: {self.user.id})")

    async def close(self):
        self.watch_pack_loop.cancel()
        self.tail_minecraft_log.cancel()
        if self.observer.is_alive():
            self.observer.stop()
            self.observer.join(timeout=3)
        await self.rcon._close()
        await super().close()

    def get_minecraft_role_mention(self, channel: discord.abc.Messageable) -> str:
        guild = getattr(channel, "guild", None)
        if guild:
            role = discord.utils.get(guild.roles, name=PING_ROLE_NAME)
            if role:
                return role.mention
        return f"@{PING_ROLE_NAME}"

    async def publish_if_announcement(self, msg: discord.Message) -> bool:
        if getattr(msg.channel, "type", None) == discord.ChannelType.news:
            try:
                await msg.publish()
                return True
            except discord.HTTPException:
                return False
        return False

    async def handle_log_line(self, line: str, chat_channel: discord.abc.Messageable):
        clean_line = ANSI_ESCAPE_RE.sub("", line).rstrip("\r\n")
        if not clean_line:
            return

        join_match = JOIN_LINE_RE.match(clean_line)
        if join_match:
            player = join_match.group(1)
            await chat_channel.send(f"🟢 **{player}** joined the game")
            return

        leave_match = LEAVE_LINE_RE.match(clean_line)
        if leave_match:
            player = leave_match.group(1)
            await chat_channel.send(f"🔴 **{player}** left the game")
            return

        chat_match = CHAT_LINE_RE.match(clean_line)
        if chat_match:
            player, msg_text = chat_match.group(1), chat_match.group(2)
            if msg_text.startswith("[Discord] "):
                return
            await chat_channel.send(f"**<{player}>** {msg_text}")

    @tasks.loop(seconds=1.0)
    async def tail_minecraft_log(self):
        if not MC_LOG_PATH.exists():
            return

        try:
            stat = MC_LOG_PATH.stat()
        except OSError:
            return

        if self._log_inode != stat.st_ino or self._log_offset is None or stat.st_size < self._log_offset:
            self._log_inode = stat.st_ino
            self._log_offset = stat.st_size
            return

        if stat.st_size == self._log_offset:
            return

        chat_channel = self.get_channel(CHAT_CHANNEL_ID) or await self.fetch_channel(CHAT_CHANNEL_ID)

        with MC_LOG_PATH.open("r", encoding="utf-8", errors="replace") as f:
            f.seek(self._log_offset)
            chunk = f.read()
            self._log_offset = f.tell()

        for raw_line in chunk.splitlines():
            await self.handle_log_line(raw_line, chat_channel)

    @tail_minecraft_log.before_loop
    async def before_tail_log(self):
        await self.wait_until_ready()

    async def process_pack_update(
        self,
        notify_channel: discord.abc.Messageable | None = None,
        extra_note: str | None = None,
        force: bool = False,
    ):
        async with self.process_lock:
            if not MRPACK_PATH.exists():
                return

            sig = get_file_signature(MRPACK_PATH)
            if not force and sig == self.last_processed_sig:
                return

            try:
                new_snapshot = read_pack_snapshot(MRPACK_PATH)
            except (zipfile.BadZipFile, ValueError) as exc:
                if notify_channel:
                    await notify_channel.send(f"❌ Invalid `.mrpack` file: `{exc}`")
                return

            if STATE_PATH.exists():
                old_snapshot = json.loads(STATE_PATH.read_text())
            else:
                old_snapshot = new_snapshot

            target = self.get_channel(CHANGELOG_CHANNEL_ID) or await self.fetch_channel(CHANGELOG_CHANNEL_ID)
            role_mention = self.get_minecraft_role_mention(target)

            changelog = await build_changelog(old_snapshot, new_snapshot, role_mention, extra_note=extra_note)
            STATE_PATH.write_text(json.dumps(new_snapshot, indent=2))
            self.last_processed_sig = sig

            published_any = False
            for chunk in split_discord_messages(changelog):
                sent = await target.send(chunk)
                if await self.publish_if_announcement(sent):
                    published_any = True

            if notify_channel and getattr(notify_channel, "id", None) != CHANGELOG_CHANNEL_ID:
                pub_note = " and published announcement" if published_any else ""
                await notify_channel.send(f"✅ Modpack updated, changelog posted{pub_note}!")

    async def on_message(self, message: discord.Message):
        if message.author.bot:
            return

        if message.channel.id == UPLOAD_CHANNEL_ID:
            mrpack_attachments = [
                att for att in message.attachments if att.filename.lower().endswith(".mrpack")
            ]
            if not mrpack_attachments:
                return

            perms = message.author.guild_permissions
            if not (perms.administrator or perms.manage_guild):
                await message.reply("⛔ You need **Manage Server** or **Administrator** permission to update the modpack.")
                return

            attachment = mrpack_attachments[-1]
            tmp_path = MRPACK_PATH.parent / f".{MRPACK_PATH.name}.tmp"
            extra_note = message.content.strip() or None

            status_msg = await message.reply(f"⏳ Downloading `{attachment.filename}`...")
            self.ignore_fs_events = True
            try:
                await attachment.save(tmp_path)
                read_pack_snapshot(tmp_path)

                os.replace(tmp_path, MRPACK_PATH)
                await asyncio.sleep(0.5)
                await status_msg.edit(content=f"📦 Installed `{attachment.filename}` as `{MRPACK_PATH.name}`. Generating changelog...")
                await self.process_pack_update(notify_channel=message.channel, extra_note=extra_note, force=True)
                await asyncio.sleep(0.5)
            except Exception as exc:
                if tmp_path.exists():
                    tmp_path.unlink(missing_ok=True)
                await status_msg.edit(content=f"❌ Failed to process `{attachment.filename}`: `{exc}`")
            finally:
                self.pack_changed.clear()
                self.ignore_fs_events = False
            return

        if message.channel.id == CHAT_CHANNEL_ID:
            text = message.content.strip()
            if not text:
                return
            author_label = message.author.display_name
            cmd = build_tellraw_command(author_label, text)
            try:
                await self.rcon.send_command(cmd)
            except Exception as exc:
                await message.add_reaction("⚠️")
                print(f"RCON tellraw error: {exc}")

    @tasks.loop(seconds=1.0)
    async def watch_pack_loop(self):
        await self.pack_changed.wait()
        while self.pack_changed.is_set():
            self.pack_changed.clear()
            await asyncio.sleep(3.0)

        await self.process_pack_update()

    @watch_pack_loop.before_loop
    async def before_watch(self):
        await self.wait_until_ready()


if __name__ == "__main__":
    AthenaBot().run(TOKEN)
