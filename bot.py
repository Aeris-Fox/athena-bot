import asyncio
import json
import os
import re
import struct
from pathlib import Path
from typing import Any, Optional

import aiohttp
from aiohttp import web
import discord
from discord import app_commands
from discord.ext import commands

BASE_DIR = Path(__file__).resolve().parent
WEB_DIR = BASE_DIR / "web"
STATE_DIR = Path(os.getenv("STATE_DIR", str(BASE_DIR / "state")))
STATE_DIR.mkdir(parents=True, exist_ok=True)

DISCORD_TOKEN = os.getenv("DISCORD_TOKEN", "").strip()
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "").strip()
GUILD_ID_RAW = os.getenv("GUILD_ID", "").strip()
ADMIN_USER_IDS_RAW = os.getenv("ADMIN_USER_IDS", "").strip()

RCON_HOST = os.getenv("RCON_HOST", "minecraft").strip()
RCON_PORT = int(os.getenv("RCON_PORT", "25575"))
RCON_PASSWORD = os.getenv("RCON_PASSWORD", "").strip()
RCON_TIMEOUT = float(os.getenv("RCON_TIMEOUT", "4.0"))

WEB_HOST = os.getenv("WEB_HOST", "0.0.0.0").strip()
WEB_PORT = int(os.getenv("WEB_PORT", "8080"))
MC_LOG_PATH = Path(os.getenv("MC_LOG_PATH", "/data/logs/latest.log"))


def parse_admin_ids(raw: str) -> set[int]:
    ids: set[int] = set()
    for part in raw.split(","):
        part = part.strip()
        if part.isdigit():
            ids.add(int(part))
    return ids


ADMIN_USER_IDS = parse_admin_ids(ADMIN_USER_IDS_RAW)


def get_host_stats() -> dict[str, Any]:
    load_1m = 0.0
    mem_used_gb = 0.0
    mem_total_gb = 0.0
    cpu_pct = 0.0
    public_ip = "10.0.0.3"
    try:
        with open("/proc/loadavg", "r", encoding="utf-8") as f:
            load_1m = float(f.read().split()[0])
        meminfo: dict[str, int] = {}
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2:
                    meminfo[parts[0].rstrip(":")] = int(parts[1])
        total_kb = meminfo.get("MemTotal", 0)
        avail_kb = meminfo.get("MemAvailable", 0)
        mem_total_gb = round(total_kb / 1024 / 1024, 1)
        mem_used_gb = round(max(0, total_kb - avail_kb) / 1024 / 1024, 1)

        num_cpus = 1
        with open("/proc/cpuinfo", "r", encoding="utf-8") as f:
            num_cpus = max(1, sum(1 for line in f if line.startswith("processor")))
        cpu_pct = round(min(100.0, max(0.0, (load_1m / num_cpus) * 100.0)), 1)
    except OSError:
        pass

    try:
        import urllib.request
        req = urllib.request.urlopen("https://api.ipify.org", timeout=1.5)
        public_ip = req.read().decode("utf-8").strip()
    except Exception:
        try:
            import socket
            public_ip = socket.gethostbyname(socket.gethostname())
        except Exception:
            pass

    return {
        "load_1m": load_1m,
        "mem_used_gb": mem_used_gb,
        "mem_total_gb": mem_total_gb,
        "cpu_pct": cpu_pct,
        "public_ip": public_ip,
    }


def read_minecraft_logs(max_lines: int = 150) -> dict[str, Any]:
    """Read the trailing lines from the configured Minecraft server log file."""
    max_lines = max(1, min(500, max_lines))
    if not MC_LOG_PATH.is_file():
        return {
            "available": False,
            "path": str(MC_LOG_PATH),
            "lines": [],
            "error": f"Log file not found at {MC_LOG_PATH}",
        }
    try:
        chunk_bytes = 262_144
        file_size = MC_LOG_PATH.stat().st_size
        with MC_LOG_PATH.open("rb") as f:
            offset = max(0, file_size - chunk_bytes)
            f.seek(offset)
            raw = f.read()
        text = raw.decode("utf-8", errors="replace")
        lines = text.splitlines()
        if offset > 0 and lines:
            lines = lines[1:]
        return {
            "available": True,
            "path": str(MC_LOG_PATH),
            "lines": lines[-max_lines:],
            "error": None,
        }
    except OSError as exc:
        return {
            "available": False,
            "path": str(MC_LOG_PATH),
            "lines": [],
            "error": str(exc),
        }


class RconClient:
    """Minimal async Source RCON client for Minecraft servers."""

    SERVERDATA_AUTH = 3
    SERVERDATA_EXECCOMMAND = 2

    def __init__(self, host: str, port: int, password: str, timeout: float = 4.0) -> None:
        self.host = host
        self.port = port
        self.password = password
        self.timeout = timeout
        self._req_id = 1

    def _next_id(self) -> int:
        self._req_id += 1
        if self._req_id > 2_000_000_000:
            self._req_id = 1
        return self._req_id

    @staticmethod
    def _pack(req_id: int, pkt_type: int, body: str) -> bytes:
        payload = body.encode("utf-8") + b"\x00\x00"
        length = 4 + 4 + len(payload)
        return struct.pack("<iii", length, req_id, pkt_type) + payload

    @staticmethod
    async def _read_exact(reader: asyncio.StreamReader, n: int) -> bytes:
        data = await reader.readexactly(n)
        return data

    async def _read_packet(self, reader: asyncio.StreamReader) -> tuple[int, int, str]:
        raw_len = await self._read_exact(reader, 4)
        (length,) = struct.unpack("<i", raw_len)
        if length < 10 or length > 65536:
            raise RuntimeError(f"Invalid RCON packet length: {length}")
        body = await self._read_exact(reader, length)
        req_id, pkt_type = struct.unpack("<ii", body[:8])
        text = body[8:-2].decode("utf-8", errors="replace")
        return req_id, pkt_type, text

    async def command(self, cmd: str) -> str:
        if not self.password:
            raise RuntimeError("RCON_PASSWORD is not configured")

        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port),
            timeout=self.timeout,
        )
        try:
            auth_id = self._next_id()
            writer.write(self._pack(auth_id, self.SERVERDATA_AUTH, self.password))
            await asyncio.wait_for(writer.drain(), timeout=self.timeout)

            resp_id, _, _ = await asyncio.wait_for(
                self._read_packet(reader),
                timeout=self.timeout,
            )
            if resp_id == -1:
                raise PermissionError("RCON authentication failed")

            cmd_id = self._next_id()
            writer.write(self._pack(cmd_id, self.SERVERDATA_EXECCOMMAND, cmd))
            await asyncio.wait_for(writer.drain(), timeout=self.timeout)

            _, _, output = await asyncio.wait_for(
                self._read_packet(reader),
                timeout=self.timeout,
            )
            return output.strip()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


class AthenaBot(commands.Bot):
    def __init__(self) -> None:
        intents = discord.Intents.default()
        intents.message_content = True
        super().__init__(command_prefix="!", intents=intents)

        self.rcon = RconClient(RCON_HOST, RCON_PORT, RCON_PASSWORD, RCON_TIMEOUT)
        self.http_session: Optional[aiohttp.ClientSession] = None
        self.web_runner: Optional[web.AppRunner] = None

    async def setup_hook(self) -> None:
        self.http_session = aiohttp.ClientSession()
        await self.start_web_server()

        if GUILD_ID_RAW.isdigit():
            guild = discord.Object(id=int(GUILD_ID_RAW))
            self.tree.copy_global_to(guild=guild)
            await self.tree.sync(guild=guild)
        else:
            await self.tree.sync()

    async def close(self) -> None:
        if self.web_runner is not None:
            await self.web_runner.cleanup()
        if self.http_session is not None and not self.http_session.closed:
            await self.http_session.close()
        await super().close()

    async def on_ready(self) -> None:
        print(f"Logged in as {self.user} (ID: {self.user.id})")

    async def query_minecraft_status(self) -> dict[str, Any]:
        online = False
        players: list[str] = []
        max_players = 0
        raw = ""

        try:
            raw = await self.rcon.command("list")
            online = True
            match = re.search(
                r"There are (\d+) of a max of (\d+) players online:(.*)",
                raw,
            )
            if match:
                max_players = int(match.group(2))
                names_part = match.group(3).strip()
                if names_part:
                    players = [p.strip() for p in names_part.split(",") if p.strip()]
        except Exception as exc:
            raw = str(exc)

        return {
            "online": online,
            "player_count": len(players),
            "max_players": max_players,
            "players": players,
            "raw": raw,
        }

    # --- Web & PWA Endpoints ---

    async def handle_index(self, request: web.Request) -> web.Response:
        index_path = WEB_DIR / "index.html"
        if not index_path.is_file():
            return web.json_response(
                {"status": "ok", "service": "ATHENA // ATH-001", "note": "web/index.html not found"},
                status=200,
            )
        return web.FileResponse(index_path)

    async def handle_manifest(self, request: web.Request) -> web.Response:
        manifest_path = WEB_DIR / "manifest.json"
        if not manifest_path.is_file():
            return web.Response(status=404, text="manifest.json not found")
        return web.FileResponse(
            manifest_path,
            headers={"Content-Type": "application/manifest+json"},
        )

    async def handle_sw(self, request: web.Request) -> web.Response:
        sw_path = WEB_DIR / "sw.js"
        if not sw_path.is_file():
            return web.Response(status=404, text="sw.js not found")
        return web.FileResponse(
            sw_path,
            headers={"Content-Type": "application/javascript"},
        )

    async def handle_api_status(self, request: web.Request) -> web.Response:
        mc_status = await self.query_minecraft_status()
        return web.json_response(
            {
                "service": "ATHENA // ATH-001",
                "minecraft": mc_status,
                "host": get_host_stats(),
            }
        )

    async def handle_api_logs(self, request: web.Request) -> web.Response:
        raw_lines = request.query.get("lines", "150")
        try:
            max_lines = int(raw_lines)
        except ValueError:
            max_lines = 150
        loop = asyncio.get_running_loop()
        payload = await loop.run_in_executor(None, read_minecraft_logs, max_lines)
        return web.json_response(payload)

    async def start_web_server(self) -> None:
        app = web.Application()
        app.router.add_get("/", self.handle_index)
        app.router.add_get("/manifest.json", self.handle_manifest)
        app.router.add_get("/sw.js", self.handle_sw)
        app.router.add_get("/api/status", self.handle_api_status)
        app.router.add_get("/api/logs", self.handle_api_logs)

        self.web_runner = web.AppRunner(app)
        await self.web_runner.setup()
        site = web.TCPSite(self.web_runner, WEB_HOST, WEB_PORT)
        await site.start()
        print(f"Athena PWA dashboard listening on {WEB_HOST}:{WEB_PORT}")


bot = AthenaBot()


def is_authorized_admin(interaction: discord.Interaction) -> bool:
    if ADMIN_USER_IDS:
        return interaction.user.id in ADMIN_USER_IDS
    perms = getattr(interaction.user, "guild_permissions", None)
    return bool(perms and perms.administrator)


@bot.tree.command(name="status", description="Check Minecraft server status and connected players.")
async def cmd_status(interaction: discord.Interaction) -> None:
    await interaction.response.defer(thinking=True)
    mc = await bot.query_minecraft_status()
    host = get_host_stats()

    embed = discord.Embed(
        title="ATHENA // ATH-001 Telemetry",
        color=discord.Color.purple(),
    )
    if mc["online"]:
        players_text = ", ".join(mc["players"]) if mc["players"] else "None"
        embed.add_field(
            name="Minecraft Server",
            value=f"Online ({mc['player_count']}/{mc['max_players']})",
            inline=True,
        )
        embed.add_field(name="Active Players", value=players_text, inline=True)
    else:
        embed.add_field(name="Minecraft Server", value="Offline / Unreachable", inline=False)

    embed.add_field(
        name="Host (mango)",
        value=f"RAM: {host['mem_used_gb']} / {host['mem_total_gb']} GB | Load: {host['load_1m']:.2f}",
        inline=False,
    )
    await interaction.followup.send(embed=embed)


@bot.tree.command(name="rcon", description="Execute a server console command via RCON (Admin only).")
@app_commands.describe(command="Minecraft command without leading slash, e.g. list or say hello")
async def cmd_rcon(interaction: discord.Interaction, command: str) -> None:
    if not is_authorized_admin(interaction):
        await interaction.response.send_message(
            "You do not have permission to run RCON commands.",
            ephemeral=True,
        )
        return

    await interaction.response.defer(thinking=True, ephemeral=True)
    try:
        output = await bot.rcon.command(command)
        display = output if output else "(Command executed with no output)"
        if len(display) > 1900:
            display = display[:1900] + "\n... (truncated)"
        await interaction.followup.send(f"```\n{display}\n```", ephemeral=True)
    except Exception as exc:
        await interaction.followup.send(f"RCON error: `{exc}`", ephemeral=True)


async def post_webhook_changelog(payload: dict[str, Any]) -> None:
    if not WEBHOOK_URL or bot.http_session is None:
        return
    title = payload.get("title") or "Modpack Update"
    summary = payload.get("summary") or json.dumps(payload, indent=2)[:1800]
    embed = {
        "title": f"ATHENA // {title}",
        "description": summary[:4000],
        "color": 0x36013F,
    }
    async with bot.http_session.post(WEBHOOK_URL, json={"embeds": [embed]}) as resp:
        resp.raise_for_status()


def main() -> None:
    if not DISCORD_TOKEN:
        raise RuntimeError("DISCORD_TOKEN environment variable is required")
    bot.run(DISCORD_TOKEN)


if __name__ == "__main__":
    main()
