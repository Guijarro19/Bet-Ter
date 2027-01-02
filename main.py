import json
import logging
import os
import random
import secrets
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional

import bcrypt
import httpx
import jwt
from fastapi import Depends, FastAPI, File, Form, HTTPException, Header, Request, UploadFile, status
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

# ==========================================
# CONFIGURACIÓN GENERAL
# ==========================================
BASE_DIR = Path(__file__).resolve().parent
DB_PATH = Path(os.environ.get("BETTER_DB_PATH") or BASE_DIR / "better.db")
STATIC_DIR = BASE_DIR / "static"
AVATARS_DIR = STATIC_DIR / "avatars"

MAX_USERS = 20
INITIAL_BALANCE = 1000.00
JWT_ALGORITHM = "HS256"
JWT_EXPIRE_DAYS = 30
# En producción define la variable de entorno BETTER_SECRET_KEY
SECRET_KEY = os.environ.get("BETTER_SECRET_KEY") or secrets.token_hex(32)
# Código que hay que dar para registrarse. Sin definir, el registro queda abierto.
INVITE_CODE = os.environ.get("BETTER_INVITE_CODE", "").strip()

MIN_PASSWORD_LENGTH = 8
MAX_PASSWORD_BYTES = 72  # límite de bcrypt
MAX_AVATAR_BYTES = 2 * 1024 * 1024
MAX_BODY_BYTES = MAX_AVATAR_BYTES + 64 * 1024

AVATARS_DIR.mkdir(parents=True, exist_ok=True)
logger = logging.getLogger("uvicorn.error")

ESPN_BASE_URL = "https://site.api.espn.com/apis/site/v2/sports"
ESPN_FEEDS = [
    {"sport": "Fútbol", "league": "LaLiga", "path": "soccer/esp.1", "has_draw": True},
    {"sport": "Fútbol", "league": "Champions League", "path": "soccer/uefa.champions", "has_draw": True},
    {"sport": "Fútbol", "league": "Premier League", "path": "soccer/eng.1", "has_draw": True},
    {"sport": "Baloncesto", "league": "NBA", "path": "basketball/nba", "has_draw": False},
    {"sport": "MMA", "league": "UFC", "path": "mma/ufc", "has_draw": False},
]
ESPN_CACHE_SECONDS = 60
ESPN_RETRY_SECONDS = 10

SETTLE_EVERY_SECONDS = 300  # liquidación automática
SETTLE_MIN_INTERVAL = 60  # por mucho que se pulse sincronizar
VOID_STATUSES = {"STATUS_CANCELED", "STATUS_POSTPONED", "STATUS_ABANDONED"}
# Sin ganador: se espera por si ESPN aún no lo ha publicado, y luego se devuelve el dinero
NO_WINNER_GRACE = timedelta(hours=12)
# Evento que ESPN ya no conoce o nunca da por terminado: se devuelve el dinero
UNRESOLVED_GRACE = timedelta(days=3)
# Margen para que un evento acabe y se liquide antes del reinicio mensual
MONTH_END_MARGIN = timedelta(hours=4)


# ==========================================
# CONSULTA Y EVALUACIÓN CONTRA ESPN
# ==========================================
def american_to_decimal(value) -> Optional[float]:
    if str(value).strip().upper() == "EVEN":
        return 2.0
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not 100 <= abs(num) <= 100000:
        return None
    return max(1.01, round(num / 100 + 1 if num > 0 else 100 / abs(num) + 1, 2))


def moneyline_odds(odds: dict, side: str) -> Optional[float]:
    """Cuota decimal de 'home' o 'away': la de cierre y, si no hay, la de apertura."""
    line = (odds.get("moneyline") or {}).get(side) or {}
    for moment in ("close", "open"):
        value = american_to_decimal((line.get(moment) or {}).get("odds"))
        if value:
            return value
    return american_to_decimal((odds.get(f"{side}TeamOdds") or {}).get("moneyLine"))


def parse_espn_event(ev: dict, comp: dict, feed: dict) -> Optional[dict]:
    if not str(ev.get("id", "")).isdigit() or not str(comp.get("id", "")).isdigit():
        return None
    competitors = comp.get("competitors") or []
    if len(competitors) < 2:
        return None
    home = next((c for c in competitors if c.get("homeAway") == "home"), competitors[0])
    away = next((c for c in competitors if c.get("homeAway") == "away"), competitors[1])

    def name(c: dict, default: str) -> str:
        return (c.get("team") or {}).get("shortDisplayName") or (c.get("athlete") or {}).get("shortName") or default

    # Una velada de UFC es un solo evento con muchos combates
    ev_id = f"espn-{ev['id']}" if comp["id"] == ev["id"] else f"espn-{ev['id']}-{comp['id']}"
    home_name, away_name = name(home, "Local"), name(away, "Visitante")
    status_type = (comp.get("status") or ev.get("status") or {}).get("type") or {}
    date = comp.get("date") or ev["date"]
    odds = (comp.get("odds") or [None])[0] or {}
    # Sin cuota de ESPN se inventa una, siempre la misma para el mismo evento
    rng = random.Random(ev_id)
    default_home, default_draw, default_away = 1.6 + rng.random(), 3.1 + rng.random() * 0.6, 1.8 + rng.random() * 1.4

    outcomes = [
        {
            "id": f"{ev_id}-1",
            "label": home_name,
            "odds": moneyline_odds(odds, "home") or round(default_home, 2),
            "competitor": str(home["id"]),
        }
    ]
    if feed["has_draw"]:
        draw = american_to_decimal((odds.get("drawOdds") or {}).get("moneyLine"))
        outcomes.append({"id": f"{ev_id}-x", "label": "Empate", "odds": draw or round(default_draw, 2), "competitor": "draw"})
    outcomes.append(
        {
            "id": f"{ev_id}-2",
            "label": away_name,
            "odds": moneyline_odds(odds, "away") or round(default_away, 2),
            "competitor": str(away["id"]),
        }
    )

    return {
        "id": ev_id,
        "feed": feed["path"],
        "espn_id": str(ev["id"]),
        "competition_id": str(comp["id"]),
        "sport": feed["sport"],
        "league": feed["league"],
        "title": f"{home_name} vs {away_name}",
        "date": date,
        "starts_at": datetime.fromisoformat(date.replace("Z", "+00:00")),
        "state": status_type.get("state", "pre"),  # 'pre', 'in', 'post'
        "status_text": status_type.get("shortDetail") or "",
        "home_logo": (home.get("team") or {}).get("logo"),
        "away_logo": (away.get("team") or {}).get("logo"),
        "market": "Resultado final (1X2)" if feed["has_draw"] else "Ganador del encuentro",
        "outcomes": outcomes,
    }


def fetch_espn_feed(feed: dict) -> List[dict]:
    try:
        res = httpx.get(f"{ESPN_BASE_URL}/{feed['path']}/scoreboard", timeout=8.0)
        res.raise_for_status()
        raw_events = res.json().get("events") or []
    except (httpx.HTTPError, ValueError) as exc:
        logger.warning("ESPN no responde para %s: %s", feed["league"], exc)
        return []

    events = []
    for raw in raw_events:
        for comp in raw.get("competitions") or []:
            try:
                event = parse_espn_event(raw, comp, feed)
            except (KeyError, TypeError, ValueError, AttributeError) as exc:
                logger.warning("Evento de ESPN ignorado en %s: %r", feed["league"], exc)
                continue
            if event:
                events.append(event)
    return events


_espn_lock = threading.Lock()
_espn_cache: dict = {"events": {}, "expires": 0.0}


def fetch_espn_events_map() -> dict:
    """Eventos de ESPN por 'espn-<id>', cacheados para no repetir peticiones."""
    with _espn_lock:
        if time.monotonic() >= _espn_cache["expires"]:
            with ThreadPoolExecutor(max_workers=len(ESPN_FEEDS)) as pool:
                feeds = list(pool.map(fetch_espn_feed, ESPN_FEEDS))
            events = {ev["id"]: ev for feed in feeds for ev in feed}
            _espn_cache["events"] = events
            _espn_cache["expires"] = time.monotonic() + (ESPN_CACHE_SECONDS if events else ESPN_RETRY_SECONDS)
        return _espn_cache["events"]


def fetch_espn_result(key: tuple) -> Optional[dict]:
    """Evento por (feed, id), esté o no en la cartelera. {} si ya no existe, None si ESPN no responde."""
    feed_path, espn_id = key
    try:
        res = httpx.get(f"{ESPN_BASE_URL}/{feed_path}/scoreboard/{espn_id}", timeout=8.0)
        if res.status_code == 404:
            return {}
        res.raise_for_status()
        data = res.json()
        return data if isinstance(data, dict) else None
    except (httpx.HTTPError, ValueError) as exc:
        logger.warning("Resultado de ESPN no disponible para %s/%s: %s", feed_path, espn_id, exc)
        return None


def evaluate_selection(sel: dict, raw: Optional[dict], now: datetime) -> Optional[str]:
    """Devuelve 'won', 'lost', 'void' (se devuelve el dinero) o None (aún sin resultado)."""
    if raw is None:
        return None
    elapsed = now - datetime.fromisoformat(sel["startsAt"])
    unresolved = "void" if elapsed > UNRESOLVED_GRACE else None

    comp = next((c for c in raw.get("competitions") or [] if str(c.get("id")) == sel["competitionId"]), None)
    if not comp:
        return unresolved
    status_type = (comp.get("status") or raw.get("status") or {}).get("type") or {}
    if status_type.get("name") in VOID_STATUSES:
        return "void"
    if not status_type.get("completed"):
        return unresolved

    competitors = {str(c.get("id")): c for c in comp.get("competitors") or []}
    if sel["competitor"] != "draw" and sel["competitor"] not in competitors:
        return "void"  # sustituido antes de competir

    scores = {cid: int(c["score"]) for cid, c in competitors.items() if str(c.get("score", "")).isdigit()}
    if len(scores) == 2:
        best = max(scores.values())
        leaders = [cid for cid, value in scores.items() if value == best]
        winner = leaders[0] if len(leaders) == 1 else "draw"
    else:
        # UFC no tiene marcador: solo indica quién ganó
        winner = next((cid for cid, c in competitors.items() if c.get("winner") is True), None)
        if winner is None:
            return "void" if elapsed > NO_WINNER_GRACE else None
    return "won" if winner == sel["competitor"] else "lost"


# ==========================================
# BASE DE DATOS (SQLITE)
# ==========================================
def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def current_season_id() -> str:
    """Devuelve la temporada actual en formato YYYY-MM (ej. '2026-12')."""
    return datetime.now().strftime("%Y-%m")


def init_db() -> None:
    conn = get_db()
    cur = conn.cursor()

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL COLLATE NOCASE,
            password_hash TEXT NOT NULL,
            avatar_url TEXT,
            balance REAL NOT NULL DEFAULT 1000.00,
            created_at TEXT NOT NULL
        );
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS bets (
            id TEXT PRIMARY KEY,
            user_id INTEGER NOT NULL,
            season_id TEXT NOT NULL,
            mode TEXT NOT NULL,
            stake REAL NOT NULL,
            total_odds REAL NOT NULL,
            potential_payout REAL NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            selections_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE
        );
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS season_winners (
            season_id TEXT PRIMARY KEY,
            winner_username TEXT NOT NULL,
            winner_balance REAL NOT NULL,
            closed_at TEXT NOT NULL
        );
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            content TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE
        );
        """
    )

    # Inicializar temporada activa si no existe
    row = cur.execute("SELECT value FROM meta WHERE key = 'current_season'").fetchone()
    if row is None:
        cur.execute(
            "INSERT INTO meta (key, value) VALUES ('current_season', ?)",
            (current_season_id(),),
        )

    conn.commit()
    conn.close()


def ensure_monthly_reset() -> str:
    """
    Comprueba si hemos cambiado de mes desde el último acceso.
    Si cambió de mes:
      1. Guarda el ganador del mes anterior en season_winners.
      2. Reinicia el saldo de todos los jugadores a INITIAL_BALANCE (1000.00 €).
      3. Actualiza current_season al mes actual.
    Esto funciona aunque el servidor no estuviera encendido justo a medianoche.
    """
    now_season = current_season_id()
    conn = get_db()
    cur = conn.cursor()

    row = cur.execute("SELECT value FROM meta WHERE key = 'current_season'").fetchone()
    saved_season = row["value"] if row else now_season

    if saved_season != now_season:
        # Con la escritura bloqueada se vuelve a mirar: otro hilo puede haber cerrado ya el mes
        cur.execute("BEGIN IMMEDIATE")
        row = cur.execute("SELECT value FROM meta WHERE key = 'current_season'").fetchone()
        saved_season = row["value"] if row else now_season

    if saved_season != now_season:
        # Guardar ganador de la temporada cerrada
        top_user = cur.execute(
            "SELECT username, balance FROM users ORDER BY balance DESC, id ASC LIMIT 1"
        ).fetchone()
        if top_user:
            cur.execute(
                """
                INSERT OR REPLACE INTO season_winners
                    (season_id, winner_username, winner_balance, closed_at)
                VALUES (?, ?, ?, ?)
                """,
                (
                    saved_season,
                    top_user["username"],
                    top_user["balance"],
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

        # Reiniciar saldo de todos los usuarios para el nuevo mes
        cur.execute("UPDATE users SET balance = ?", (INITIAL_BALANCE,))
        cur.execute(
            "UPDATE meta SET value = ? WHERE key = 'current_season'",
            (now_season,),
        )
        conn.commit()

    conn.close()
    return now_season


# ==========================================
# SEGURIDAD: CONTRASEÑAS Y TOKENS JWT
# ==========================================
def hash_password(plain_password: str) -> str:
    salt = bcrypt.gensalt()
    return bcrypt.hashpw(plain_password.encode("utf-8"), salt).decode("utf-8")


def verify_password(plain_password: str, password_hash: str) -> bool:
    encoded = plain_password.encode("utf-8")
    if len(encoded) > MAX_PASSWORD_BYTES:
        return False
    return bcrypt.checkpw(encoded, password_hash.encode("utf-8"))


class RateLimiter:
    """Límite de intentos en memoria, por clave y ventana de tiempo."""

    def __init__(self, window_seconds: int):
        self.window = window_seconds
        self.attempts: dict = {}
        self.lock = threading.Lock()

    def acquire(self, limits: dict) -> None:
        """Apunta un intento en cada clave, o lanza 429 si alguna está agotada."""
        now = time.monotonic()
        with self.lock:
            self.attempts = {
                key: recent
                for key, times in self.attempts.items()
                if (recent := [t for t in times if now - t < self.window])
            }
            if any(len(self.attempts.get(key, [])) >= limit for key, limit in limits.items()):
                raise HTTPException(
                    status_code=429, detail="Demasiados intentos. Espera unos minutos."
                )
            for key in limits:
                self.attempts.setdefault(key, []).append(now)

    def release(self, limits: dict) -> None:
        """Descuenta un intento que resultó correcto."""
        with self.lock:
            for key in limits:
                if self.attempts.get(key):
                    self.attempts[key].pop()


auth_limiter = RateLimiter(window_seconds=300)


def client_ip(request: Request) -> str:
    return request.client.host if request.client else "desconocida"


IMAGE_EXTENSIONS = {".png", ".jpg", ".jpeg", ".webp", ".gif"}


def read_avatar(avatar: UploadFile) -> tuple:
    """Valida extensión, tamaño y firma de la imagen. Devuelve (nombre, contenido)."""
    if Path(avatar.filename or "").suffix.lower() not in IMAGE_EXTENSIONS:
        raise HTTPException(
            status_code=400, detail="Formato de imagen no válido (usa JPG, PNG, WEBP o GIF)."
        )
    content = avatar.file.read(MAX_AVATAR_BYTES + 1)
    if len(content) > MAX_AVATAR_BYTES:
        raise HTTPException(status_code=413, detail="La imagen no puede superar los 2 MB.")
    if content.startswith(b"\x89PNG\r\n\x1a\n"):
        ext = ".png"
    elif content.startswith(b"\xff\xd8\xff"):
        ext = ".jpg"
    elif content.startswith((b"GIF87a", b"GIF89a")):
        ext = ".gif"
    elif content[:4] == b"RIFF" and content[8:12] == b"WEBP":
        ext = ".webp"
    else:
        raise HTTPException(status_code=400, detail="El fichero no es una imagen válida.")
    return f"{secrets.token_hex(12)}{ext}", content


class BodySizeLimitMiddleware:
    """Corta las peticiones demasiado grandes antes de que lleguen al disco."""

    def __init__(self, app, max_bytes: int):
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        received = 0

        async def limited_receive():
            nonlocal received
            message = await receive()
            received += len(message.get("body", b""))
            if received > self.max_bytes:
                raise HTTPException(status_code=413, detail="Petición demasiado grande.")
            return message

        await self.app(scope, limited_receive, send)


def create_token(user_id: int, username: str) -> str:
    payload = {
        "sub": str(user_id),
        "username": username,
        "exp": datetime.now(timezone.utc) + timedelta(days=JWT_EXPIRE_DAYS),
    }
    return jwt.encode(payload, SECRET_KEY, algorithm=JWT_ALGORITHM)


def get_current_user(authorization: Optional[str] = Header(default=None)) -> dict:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Sesión no iniciada o token inválido.",
        )
    token = authorization.split(" ", 1)[1].strip()
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[JWT_ALGORITHM])
        user_id = int(payload["sub"])
    except (jwt.PyJWTError, ValueError, KeyError):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Tu sesión ha caducado. Vuelve a iniciar sesión.",
        )

    ensure_monthly_reset()
    conn = get_db()
    user = conn.execute(
        "SELECT id, username, avatar_url, balance, created_at FROM users WHERE id = ?",
        (user_id,),
    ).fetchone()
    conn.close()

    if not user:
        raise HTTPException(status_code=401, detail="Usuario no encontrado.")
    return dict(user)


# ==========================================
# MODELOS PYDANTIC
# ==========================================
class LoginRequest(BaseModel):
    username: str = Field(..., min_length=2, max_length=24)
    password: str = Field(..., min_length=1, max_length=128)


class BetSelection(BaseModel):
    eventId: str
    outcomeId: str
    # Cuota que vio el jugador: solo sirve para avisarle si ha cambiado
    odds: float = Field(..., gt=1.0, allow_inf_nan=False)


class PlaceBetRequest(BaseModel):
    mode: str = Field(..., pattern="^(simple|combinada)$")
    stake: float = Field(..., ge=0.01, le=1_000_000, allow_inf_nan=False)
    selections: List[BetSelection] = Field(..., min_length=1, max_length=20)


class ChatMessageRequest(BaseModel):
    content: str = Field(..., min_length=1, max_length=500)


# ==========================================
# APLICACIÓN FASTAPI
# ==========================================
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    ensure_monthly_reset()
    if not INVITE_CODE:
        logger.warning("BETTER_INVITE_CODE sin definir: cualquiera puede registrarse.")
    stop = threading.Event()
    worker = threading.Thread(target=settle_loop, args=(stop,), daemon=True)
    worker.start()
    yield
    stop.set()


app = FastAPI(title="Bet-Ter API", lifespan=lifespan)
app.add_middleware(BodySizeLimitMiddleware, max_bytes=MAX_BODY_BYTES)

# Servir archivos estáticos y avatares subidos
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
def serve_frontend():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/info")
def get_info():
    season = ensure_monthly_reset()
    conn = get_db()
    count = conn.execute("SELECT COUNT(*) as c FROM users").fetchone()["c"]
    winners = conn.execute(
        "SELECT season_id, winner_username, winner_balance FROM season_winners ORDER BY season_id DESC LIMIT 6"
    ).fetchall()
    conn.close()
    return {
        "season": season,
        "users_count": count,
        "max_users": MAX_USERS,
        "initial_balance": INITIAL_BALANCE,
        "invite_required": bool(INVITE_CODE),
        "recent_winners": [dict(w) for w in winners],
    }


@app.get("/api/events")
def list_events():
    return {
        "events": [
            {
                "id": ev["id"],
                "sport": ev["sport"],
                "league": ev["league"],
                "title": ev["title"],
                "homeLogo": ev["home_logo"],
                "awayLogo": ev["away_logo"],
                "date": ev["date"],
                "eventState": ev["state"],
                "statusText": ev["status_text"],
                "mainMarket": {"name": ev["market"], "outcomes": ev["outcomes"]},
            }
            for ev in fetch_espn_events_map().values()
        ]
    }


@app.post("/api/register")
def register(
    request: Request,
    username: str = Form(...),
    password: str = Form(...),
    invite_code: str = Form(default=""),
    avatar: Optional[UploadFile] = File(default=None),
):
    ensure_monthly_reset()
    if INVITE_CODE:
        limits = {("registro", client_ip(request)): 10}
        auth_limiter.acquire(limits)
        if not secrets.compare_digest(invite_code.strip().encode("utf-8"), INVITE_CODE.encode("utf-8")):
            raise HTTPException(status_code=403, detail="Código de invitación incorrecto.")
        auth_limiter.release(limits)

    clean_user = username.strip()
    if len(clean_user) < 2 or len(clean_user) > 24:
        raise HTTPException(
            status_code=400, detail="El nombre de usuario debe tener entre 2 y 24 caracteres."
        )
    if len(password) < MIN_PASSWORD_LENGTH:
        raise HTTPException(
            status_code=400,
            detail=f"La contraseña debe tener al menos {MIN_PASSWORD_LENGTH} caracteres.",
        )
    if len(password.encode("utf-8")) > MAX_PASSWORD_BYTES:
        raise HTTPException(status_code=400, detail="La contraseña es demasiado larga.")

    # Foto de perfil opcional
    filename, avatar_bytes, avatar_url = None, b"", None
    if avatar and avatar.filename:
        filename, avatar_bytes = read_avatar(avatar)
        avatar_url = f"/static/avatars/{filename}"
    pw_hash = hash_password(password)

    conn = get_db()
    try:
        cur = conn.cursor()
        # Bloquea la escritura: el límite de jugadores no se puede saltar en paralelo
        cur.execute("BEGIN IMMEDIATE")

        total_users = cur.execute("SELECT COUNT(*) AS c FROM users").fetchone()["c"]
        if total_users >= MAX_USERS:
            raise HTTPException(
                status_code=403,
                detail=f"Grupo completo: se ha alcanzado el límite de {MAX_USERS} jugadores.",
            )
        if cur.execute("SELECT id FROM users WHERE username = ?", (clean_user,)).fetchone():
            raise HTTPException(
                status_code=409,
                detail="Ese nombre de usuario ya está en uso. Elige otro.",
            )

        cur.execute(
            """
            INSERT INTO users (username, password_hash, avatar_url, balance, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (clean_user, pw_hash, avatar_url, INITIAL_BALANCE, datetime.now(timezone.utc).isoformat()),
        )
        user_id = cur.lastrowid
        if filename:
            (AVATARS_DIR / filename).write_bytes(avatar_bytes)
        conn.commit()
    finally:
        conn.close()

    token = create_token(user_id, clean_user)
    return {
        "token": token,
        "user": {
            "id": user_id,
            "username": clean_user,
            "avatar_url": avatar_url,
            "balance": INITIAL_BALANCE,
        },
    }


@app.post("/api/login")
def login(data: LoginRequest, request: Request):
    ensure_monthly_reset()
    clean_user = data.username.strip()
    ip = client_ip(request)
    limits = {("login", ip, clean_user.lower()): 10, ("login", ip): 50}
    auth_limiter.acquire(limits)
    conn = get_db()
    user = conn.execute(
        "SELECT id, username, password_hash, avatar_url, balance FROM users WHERE username = ?",
        (clean_user,),
    ).fetchone()
    conn.close()

    if not user or not verify_password(data.password, user["password_hash"]):
        raise HTTPException(
            status_code=401, detail="Usuario o contraseña incorrectos."
        )
    auth_limiter.release(limits)

    token = create_token(user["id"], user["username"])
    return {
        "token": token,
        "user": {
            "id": user["id"],
            "username": user["username"],
            "avatar_url": user["avatar_url"],
            "balance": round(user["balance"], 2),
        },
    }


@app.get("/api/me")
def get_me(user: dict = Depends(get_current_user)):
    return {"user": user, "season": current_season_id()}


@app.post("/api/me/avatar")
def update_avatar(
    avatar: UploadFile = File(...),
    user: dict = Depends(get_current_user),
):
    filename, content = read_avatar(avatar)
    (AVATARS_DIR / filename).write_bytes(content)
    avatar_url = f"/static/avatars/{filename}"

    conn = get_db()
    conn.execute(
        "UPDATE users SET avatar_url = ? WHERE id = ?", (avatar_url, user["id"])
    )
    conn.commit()
    conn.close()
    if user["avatar_url"]:
        (AVATARS_DIR / Path(user["avatar_url"]).name).unlink(missing_ok=True)
    return {"avatar_url": avatar_url}


@app.get("/api/bets")
def list_my_bets(user: dict = Depends(get_current_user)):
    season = ensure_monthly_reset()
    conn = get_db()
    rows = conn.execute(
        """
        SELECT id, season_id, mode, stake, total_odds, potential_payout, status, selections_json, created_at
        FROM bets
        WHERE user_id = ? AND season_id = ?
        ORDER BY created_at DESC
        """,
        (user["id"], season),
    ).fetchall()
    conn.close()

    bets = []
    for r in rows:
        bets.append(
            {
                "id": r["id"],
                "seasonId": r["season_id"],
                "mode": r["mode"],
                "stake": r["stake"],
                "totalOdds": r["total_odds"],
                "potentialPayout": r["potential_payout"],
                "status": r["status"],
                "selections": json.loads(r["selections_json"]),
                "createdAt": r["created_at"],
            }
        )
    return {"bets": bets, "season": season}


@app.post("/api/bets")
def place_bet(data: PlaceBetRequest, user: dict = Depends(get_current_user)):
    season = ensure_monthly_reset()
    count = len(data.selections)
    if data.mode == "combinada" and count < 2:
        raise HTTPException(
            status_code=400, detail="Una apuesta combinada necesita al menos 2 selecciones."
        )

    if data.mode == "combinada" and len({s.eventId for s in data.selections}) < count:
        raise HTTPException(
            status_code=400, detail="Una combinada no puede repetir el mismo evento."
        )

    # El evento, el resultado y la cuota salen siempre del servidor, nunca del cliente
    espn_map = fetch_espn_events_map()
    selections = []
    for s in data.selections:
        event = espn_map.get(s.eventId)
        outcome = next((o for o in event["outcomes"] if o["id"] == s.outcomeId), None) if event else None
        if not outcome:
            raise HTTPException(
                status_code=400,
                detail="No se puede verificar uno de los eventos. Actualiza la cartelera.",
            )
        if event["state"] != "pre" or event["starts_at"] <= datetime.now(timezone.utc):
            raise HTTPException(
                status_code=400,
                detail=f"El evento '{event['title']}' ya ha comenzado o finalizado. Apuesta bloqueada.",
            )
        # Si se cobrase tras el reinicio de saldos, apostar a final de mes saldría gratis
        if (event["starts_at"] + MONTH_END_MARGIN).astimezone().strftime("%Y-%m") != season:
            raise HTTPException(
                status_code=400,
                detail=f"'{event['title']}' termina en otra temporada. Podrás apostar cuando empiece el mes.",
            )
        if abs(outcome["odds"] - s.odds) > 0.001:
            raise HTTPException(
                status_code=409,
                detail=f"La cuota de '{outcome['label']}' ha cambiado a {outcome['odds']:.2f}. Revisa el boleto.",
            )
        selections.append(
            {
                "eventId": event["id"],
                "feed": event["feed"],
                "espnId": event["espn_id"],
                "competitionId": event["competition_id"],
                "competitor": outcome["competitor"],
                "startsAt": event["starts_at"].isoformat(),
                "eventTitle": event["title"],
                "marketName": event["market"],
                "outcomeId": outcome["id"],
                "label": outcome["label"],
                "odds": outcome["odds"],
            }
        )

    stake = round(data.stake, 2)
    if data.mode == "combinada":
        total_stake = stake
        total_odds = 1.0
        for sel in selections:
            total_odds *= sel["odds"]
        tickets = [(round(total_odds, 2), selections)]
    else:
        total_stake = round(stake * count, 2)
        tickets = [(sel["odds"], [sel]) for sel in selections]

    now_label = datetime.now().strftime("%d/%m · %H:%M")
    conn = get_db()
    try:
        cur = conn.cursor()
        # Comprobar y cobrar en una sola sentencia: dos apuestas a la vez no gastan el mismo saldo
        charged = cur.execute(
            "UPDATE users SET balance = ROUND(balance - ?, 2) WHERE id = ? AND balance >= ?",
            (total_stake, user["id"], total_stake),
        )
        if charged.rowcount != 1:
            raise HTTPException(status_code=400, detail="Saldo insuficiente para esta apuesta.")
        for ticket_odds, ticket_selections in tickets:
            cur.execute(
                """
                INSERT INTO bets (id, user_id, season_id, mode, stake, total_odds, potential_payout, status, selections_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
                """,
                (
                    f"BET-{secrets.token_hex(8)}",
                    user["id"],
                    season,
                    data.mode,
                    stake,
                    ticket_odds,
                    round(stake * ticket_odds, 2),
                    json.dumps(ticket_selections, ensure_ascii=False),
                    now_label,
                ),
            )
        new_balance = cur.execute(
            "SELECT balance FROM users WHERE id = ?", (user["id"],)
        ).fetchone()["balance"]
        conn.commit()
    finally:
        conn.close()
    return {"balance": new_balance, "charged": total_stake}


_settle_lock = threading.Lock()
_last_settle = float("-inf")


def settle_pending_bets() -> int:
    """Liquida las apuestas pendientes cuyos eventos ya han empezado. Devuelve cuántas."""
    global _last_settle
    if not _settle_lock.acquire(blocking=False):
        return 0  # ya hay otra en marcha
    try:
        if time.monotonic() - _last_settle < SETTLE_MIN_INTERVAL:
            return 0
        _last_settle = time.monotonic()
        ensure_monthly_reset()

        conn = get_db()
        try:
            pending = conn.execute(
                "SELECT id, user_id, stake, selections_json FROM bets WHERE status = 'pending'"
            ).fetchall()
            now = datetime.now(timezone.utc)
            tickets = [(bet, json.loads(bet["selections_json"])) for bet in pending]
            keys = {
                (sel["feed"], sel["espnId"])
                for _, selections in tickets
                for sel in selections
                if "espnId" in sel and datetime.fromisoformat(sel["startsAt"]) <= now
            }
            if not keys:
                return 0
            with ThreadPoolExecutor(max_workers=5) as pool:
                results = dict(zip(keys, pool.map(fetch_espn_result, keys)))

            settled = 0
            for bet, selections in tickets:
                try:
                    settled += settle_ticket(conn, bet, selections, results, now)
                except (KeyError, TypeError, ValueError, AttributeError) as exc:
                    logger.warning("No se puede liquidar %s: %r", bet["id"], exc)
            conn.commit()
            return settled
        finally:
            conn.close()
    finally:
        _settle_lock.release()


def settle_ticket(conn: sqlite3.Connection, bet, selections: list, results: dict, now: datetime) -> int:
    outcomes = [
        evaluate_selection(sel, results.get((sel["feed"], sel["espnId"])), now) if "espnId" in sel else None
        for sel in selections
    ]
    if "lost" in outcomes:
        status, odds, payout = "lost", None, 0.0
    elif None in outcomes:
        return 0
    else:
        # Lo anulado cuenta como cuota 1; si se anula todo, se devuelve lo apostado
        odds = 1.0
        for sel, outcome in zip(selections, outcomes):
            if outcome == "won":
                odds *= sel["odds"]
        status = "won" if "won" in outcomes else "void"
        odds = round(odds, 2)
        payout = round(bet["stake"] * odds, 2)

    # Solo paga quien la saca de pendiente, así nunca se cobra dos veces
    claimed = conn.execute(
        """
        UPDATE bets SET status = ?, total_odds = COALESCE(?, total_odds),
            potential_payout = CASE WHEN ? = 'lost' THEN potential_payout ELSE ? END
        WHERE id = ? AND status = 'pending'
        """,
        (status, odds, status, payout, bet["id"]),
    )
    if claimed.rowcount != 1:
        return 0
    if payout:
        conn.execute(
            "UPDATE users SET balance = ROUND(balance + ?, 2) WHERE id = ?", (payout, bet["user_id"])
        )
    return 1


def settle_loop(stop: threading.Event) -> None:
    while not stop.is_set():
        try:
            settled = settle_pending_bets()
            if settled:
                logger.info("Liquidadas %d apuestas", settled)
        except Exception:
            logger.exception("Fallo en la liquidación automática")
        stop.wait(SETTLE_EVERY_SECONDS)


@app.post("/api/bets/sync")
def sync_pending_bets(user: dict = Depends(get_current_user)):
    return {"settled": settle_pending_bets()}


@app.get("/api/ranking")
def get_ranking(user: dict = Depends(get_current_user)):
    season = ensure_monthly_reset()
    conn = get_db()
    users_rows = conn.execute(
        "SELECT id, username, avatar_url, balance FROM users ORDER BY balance DESC, id ASC"
    ).fetchall()

    ranking = []
    for u in users_rows:
        bets_rows = conn.execute(
            """
            SELECT stake, potential_payout, status
            FROM bets
            WHERE user_id = ? AND season_id = ? AND status IN ('won', 'lost')
            ORDER BY rowid DESC
            """,
            (u["id"], season),
        ).fetchall()

        won = sum(1 for b in bets_rows if b["status"] == "won")
        lost = sum(1 for b in bets_rows if b["status"] == "lost")
        staked = sum(b["stake"] for b in bets_rows)
        returned = sum(b["potential_payout"] for b in bets_rows if b["status"] == "won")

        # Calcular racha actual
        streak = 0
        for b in bets_rows:
            if streak == 0:
                streak = 1 if b["status"] == "won" else -1
            elif streak > 0 and b["status"] == "won":
                streak += 1
            elif streak < 0 and b["status"] == "lost":
                streak -= 1
            else:
                break

        ranking.append(
            {
                "id": u["id"],
                "name": u["username"],
                "avatarUrl": u["avatar_url"],
                "avatar": u["username"][0].upper(),
                "balance": round(u["balance"], 2),
                "won": won,
                "lost": lost,
                "staked": round(staked, 2),
                "returned": round(returned, 2),
                "streak": streak,
                "isUser": u["id"] == user["id"],
            }
        )

    conn.close()
    return {"season": season, "ranking": ranking, "max_users": MAX_USERS}


@app.get("/api/chat")
def get_chat_messages(user: dict = Depends(get_current_user)):
    conn = get_db()
    rows = conn.execute(
        """
        SELECT m.id, m.content, m.created_at, u.id AS user_id, u.username, u.avatar_url
        FROM messages m
        JOIN users u ON u.id = m.user_id
        ORDER BY m.id DESC
        LIMIT 100
        """
    ).fetchall()
    conn.close()

    messages = [
        {
            "id": r["id"],
            "content": r["content"],
            "createdAt": r["created_at"],
            "username": r["username"],
            "avatarUrl": r["avatar_url"],
            "avatar": r["username"][0].upper(),
            "isUser": r["user_id"] == user["id"],
        }
        for r in reversed(rows)
    ]
    return {"messages": messages}


@app.post("/api/chat")
def post_chat_message(
    data: ChatMessageRequest,
    user: dict = Depends(get_current_user),
):
    text = data.content.strip()
    if not text:
        raise HTTPException(status_code=400, detail="El mensaje no puede estar vacío.")

    now_label = datetime.now().strftime("%d/%m · %H:%M")
    conn = get_db()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO messages (user_id, content, created_at) VALUES (?, ?, ?)",
        (user["id"], text, now_label),
    )
    msg_id = cur.lastrowid
    conn.commit()
    conn.close()

    return {
        "id": msg_id,
        "content": text,
        "createdAt": now_label,
        "username": user["username"],
        "avatarUrl": user["avatar_url"],
        "avatar": user["username"][0].upper(),
        "isUser": True,
    }