import asyncio
import os
import sqlite3
from datetime import datetime, timezone


class PlayLog:
    """Keeps every song the station's Spotify account plays, so kscu.org/playlists/ can show full days.

    Spotify's recently-played list only holds the last 50 plays, so this asks for it every few minutes and saves
    anything new to SQLite. If the server was down long enough that more than 50 songs went by, the missing stretch
    is saved as a gap, so whoever reads the log can say so instead of quietly skipping songs.
    """

    pollSeconds = 300   # 50 songs is roughly 2-3 hours of radio, so every 5 minutes leaves plenty of room
    maxRows = 500       # most songs /tracks/history returns at once

    def __init__(self, queryService, filename="data/plays.db"):
        self.qs = queryService
        self.filename = filename
        os.makedirs(os.path.dirname(filename) or ".", exist_ok=True)
        with sqlite3.connect(self.filename) as conn:
            conn.execute("""CREATE TABLE IF NOT EXISTS plays (
                played_at TEXT PRIMARY KEY, id TEXT, name TEXT, artists TEXT, link TEXT, image TEXT, release_date TEXT)""")
            conn.execute("CREATE TABLE IF NOT EXISTS gaps (gap_from TEXT, gap_to TEXT, PRIMARY KEY (gap_from, gap_to))")
            conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)")

    @staticmethod
    def normalTime(s):
        # Spotify mixes "...:05Z" and "...:05.123Z"; store one sortable format
        t = datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)
        return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"

    def toPlay(self, item):
        track = item.get("track") or {}
        if not item.get("played_at") or not track.get("name"):
            return None
        images = track.get("album", {}).get("images", [])
        releaseDate = track.get("album", {}).get("release_date") or ""
        return {
            "played_at": self.normalTime(item["played_at"]),
            "id": track.get("id"),
            "name": track.get("name"),
            "artists": self.qs.grammaticalJoin([a["name"] for a in track.get("artists", []) if a.get("name")]),
            "link": track.get("external_urls", {}).get("spotify"),
            "image": images[0]["url"] if images else None,
            "release_date": releaseDate.split("-")[0] or None,
        }

    def save(self, items):
        """Store a recently-played response (newest first, as Spotify sends it). Returns how many songs were new."""
        plays = [p for p in map(self.toPlay, items) if p]
        if not plays:
            return 0
        oldest = min(p["played_at"] for p in plays)
        with sqlite3.connect(self.filename) as conn:
            latest = conn.execute("SELECT MAX(played_at) FROM plays").fetchone()[0]
            before = conn.total_changes
            conn.executemany("""INSERT OR IGNORE INTO plays (played_at, id, name, artists, link, image, release_date)
                VALUES (:played_at, :id, :name, :artists, :link, :image, :release_date)""", plays)
            added = conn.total_changes - before
            # A full list of 50 that starts after our newest saved song means songs in between scrolled off
            if latest and oldest > latest and len(items) >= 50:
                conn.execute("INSERT OR IGNORE INTO gaps VALUES (?, ?)", (latest, oldest))
                print(f"SYSTEM: Play log gap, songs between {latest} and {oldest} were missed")
            conn.execute("INSERT OR IGNORE INTO meta VALUES ('started', ?)", (oldest,))
        return added

    def history(self, since=None, limit=None):
        limit = max(1, min(int(limit or self.maxRows), self.maxRows))
        since = self.normalTime(since) if since else "0"
        with sqlite3.connect(self.filename) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM plays WHERE played_at > ? ORDER BY played_at LIMIT ?",
                                (since, limit)).fetchall()
            gaps = conn.execute("SELECT gap_from, gap_to FROM gaps WHERE gap_to > ? ORDER BY gap_from",
                                (since,)).fetchall()
            started = conn.execute("SELECT value FROM meta WHERE key = 'started'").fetchone()
        tracks = [dict(r) for r in rows]
        return {
            "since": since if since != "0" else None,
            "logStarted": started[0] if started else None,   # songs before this were never logged here
            "more": len(tracks) == limit,                    # ask again with since = the last song's played_at
            "tracks": tracks,
            "gaps": [{"from": g["gap_from"], "to": g["gap_to"]} for g in gaps],
        }

    async def poll(self):
        response = await self.qs.client.get(
            "https://api.spotify.com/v1/me/player/recently-played?limit=50",
            headers={"Authorization": f"Bearer {await self.qs.getAccessToken()}"})
        if response.status_code == 401:
            self.qs.activeToken = None   # refreshed on the next poll
            return 0
        if response.status_code == 429:
            await asyncio.sleep(int(response.headers.get("Retry-After", 30)))
            return 0
        if response.status_code != 200:
            print(f"SYSTEM: Play log couldn't read recently played ({response.status_code})")
            return 0
        return self.save(response.json().get("items", []))

    async def watchdog(self):
        while True:
            try:
                await self.poll()
            except Exception as e:
                print(f"Play log error: {e}")
            await asyncio.sleep(self.pollSeconds)
