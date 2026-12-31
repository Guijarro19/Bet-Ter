import json
import os
import secrets
import shutil
import sqlite3
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional

import bcrypt
import httpx
import jwt
from fastapi import Depends, FastAPI, File, Form, HTTPException, Header, UploadFile, status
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

AVATARS_DIR.mkdir(parents=True, exist_ok=True)

ESPN_URLS = {
    "espn_soccer_laliga": "https://site.api.espn.com/apis/site/v2/sports/soccer/esp.1/scoreboard",
    "espn_soccer_champions": "https://site.api.espn.com/apis/site/v2/sports/soccer/uefa.champions/scoreboard",
    "espn_soccer_premier": "https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/scoreboard",
    "espn_nba": "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard",
    "espn_ufc": "https://site.api.espn.com/apis/site/v2/sports/mma/ufc/scoreboard",
}


# ==========================================
# CONSULTA Y EVALUACIÓN CONTRA ESPN
# ==========================================
def fetch_espn_events_map() -> dict:
    """Descarga los eventos actuales de ESPN y devuelve un diccionario keyed por 'espn-<id>'."""
    events_map = {}
    with httpx.Client(timeout=8.0) as client:
        for url in ESPN_URLS.values():
            try:
                res = client.get(url)
                if res.status_code != 200:
                    continue
                data = res.json()
                for ev in data.get("events", []):
                    comp = (ev.get("competitions") or [None])[0]
                    if not comp:
                        continue
                    competitors = comp.get("competitors", [])
                    home = next((c for c in competitors if c.get("homeAway") == "home"), competitors[0] if competitors else None)
                    away = next((c for c in competitors if c.get("homeAway") == "away"), competitors[1] if len(competitors) > 1 else None)
                    if not home or not away:
                        continue

                    ev_id = f"espn-{ev['id']}"
                    state = (ev.get("status", {}).get("type", {}) or {}).get("state", "pre")
                    home_name = (home.get("team") or {}).get("shortDisplayName") or (home.get("athlete") or {}).get("shortName") or ""
                    away_name = (away.get("team") or {}).get("shortDisplayName") or (away.get("athlete") or {}).get("shortName") or ""
                    home_score = int(home["score"]) if str(home.get("score", "")).isdigit() else None
                    away_score = int(away["score"]) if str(away.get("score", "")).isdigit() else None

                    events_map[ev_id] = {
                        "state": state,  # 'pre', 'in', 'post'
                        "home_name": home_name,
                        "away_name": away_name,
                        "home_score": home_score,
                        "away_score": away_score,
                    }
            except Exception:
                continue
    return events_map


def evaluate_selection(sel: dict, ev_info: dict) -> Optional[bool]:
    """
    Devuelve True (acierto), False (fallo) o None (aún no terminado o no evaluable).
    """
    if ev_info["state"] != "post":
        return None
    hs, aws = ev_info["home_score"], ev_info["away_score"]
    if hs is None or aws is None:
        return None

    label = (sel.get("label") or "").strip().lower()
    home_name = ev_info["home_name"].strip().lower()
    away_name = ev_info["away_name"].strip().lower()

    if label == "empate":
        return hs == aws
    if label == home_name or (sel.get("outcomeId") or "").endswith("-1"):
        return hs > aws
    if label == away_name or (sel.get("outcomeId") or "").endswith("-2"):
        return aws > hs
    return None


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
    return bcrypt.checkpw(plain_password.encode("utf-8"), password_hash.encode("utf-8"))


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
    password: str = Field(..., min_length=4, max_length=128)


class BetSelection(BaseModel):
    eventId: Optional[str] = None
    eventTitle: str
    marketName: str
    outcomeId: Optional[str] = None
    label: str
    odds: float = Field(..., gt=1.0)


class PlaceBetRequest(BaseModel):
    mode: str = Field(..., pattern="^(simple|combinada)$")
    stake: float = Field(..., gt=0)
    selections: List[BetSelection] = Field(..., min_length=1)


class ChatMessageRequest(BaseModel):
    content: str = Field(..., min_length=1, max_length=500)


# ==========================================
# APLICACIÓN FASTAPI
# ==========================================
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    ensure_monthly_reset()
    yield


app = FastAPI(title="Bet-Ter API", lifespan=lifespan)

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
        "recent_winners": [dict(w) for w in winners],
    }


@app.post("/api/register")
def register(
    username: str = Form(...),
    password: str = Form(...),
    avatar: Optional[UploadFile] = File(default=None),
):
    ensure_monthly_reset()
    clean_user = username.strip()
    if len(clean_user) < 2 or len(clean_user) > 24:
        raise HTTPException(
            status_code=400, detail="El nombre de usuario debe tener entre 2 y 24 caracteres."
        )
    if len(password) < 4:
        raise HTTPException(
            status_code=400, detail="La contraseña debe tener al menos 4 caracteres."
        )

    conn = get_db()
    cur = conn.cursor()

    # Límite estricto de 20 jugadores
    total_users = cur.execute("SELECT COUNT(*) AS c FROM users").fetchone()["c"]
    if total_users >= MAX_USERS:
        conn.close()
        raise HTTPException(
            status_code=403,
            detail=f"Grupo completo: se ha alcanzado el límite de {MAX_USERS} jugadores.",
        )

    existing = cur.execute(
        "SELECT id FROM users WHERE username = ?", (clean_user,)
    ).fetchone()
    if existing:
        conn.close()
        raise HTTPException(
            status_code=409,
            detail="Ese nombre de usuario ya está en uso. Elige otro.",
        )

    # Guardar foto de perfil opcional
    avatar_url = None
    if avatar and avatar.filename:
        ext = Path(avatar.filename).suffix.lower()
        if ext not in {".png", ".jpg", ".jpeg", ".webp", ".gif"}:
            conn.close()
            raise HTTPException(
                status_code=400, detail="Formato de imagen no válido (usa JPG, PNG, WEBP o GIF)."
            )
        filename = f"{secrets.token_hex(12)}{ext}"
        dest_path = AVATARS_DIR / filename
        with dest_path.open("wb") as buffer:
            shutil.copyfileobj(avatar.file, buffer)
        avatar_url = f"/static/avatars/{filename}"

    pw_hash = hash_password(password)
    now_iso = datetime.now(timezone.utc).isoformat()
    cur.execute(
        """
        INSERT INTO users (username, password_hash, avatar_url, balance, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (clean_user, pw_hash, avatar_url, INITIAL_BALANCE, now_iso),
    )
    user_id = cur.lastrowid
    conn.commit()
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
def login(data: LoginRequest):
    ensure_monthly_reset()
    clean_user = data.username.strip()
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
    ext = Path(avatar.filename or "").suffix.lower()
    if ext not in {".png", ".jpg", ".jpeg", ".webp", ".gif"}:
        raise HTTPException(
            status_code=400, detail="Formato de imagen no válido (usa JPG, PNG, WEBP o GIF)."
        )
    filename = f"{secrets.token_hex(12)}{ext}"
    dest_path = AVATARS_DIR / filename
    with dest_path.open("wb") as buffer:
        shutil.copyfileobj(avatar.file, buffer)
    avatar_url = f"/static/avatars/{filename}"

    conn = get_db()
    conn.execute(
        "UPDATE users SET avatar_url = ? WHERE id = ?", (avatar_url, user["id"])
    )
    conn.commit()
    conn.close()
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

    # Verificar contra ESPN que ningún evento haya comenzado ni finalizado
    espn_map = fetch_espn_events_map()
    for s in data.selections:
        if s.eventId and s.eventId in espn_map:
            if espn_map[s.eventId]["state"] != "pre":
                raise HTTPException(
                    status_code=400,
                    detail=f"El evento '{s.eventTitle}' ya ha comenzado o finalizado. Apuesta bloqueada.",
                )

    total_stake = round(data.stake if data.mode == "combinada" else data.stake * count, 2)

    conn = get_db()
    cur = conn.cursor()
    fresh_user = cur.execute(
        "SELECT balance FROM users WHERE id = ?", (user["id"],)
    ).fetchone()
    if not fresh_user or fresh_user["balance"] < total_stake:
        conn.close()
        raise HTTPException(status_code=400, detail="Saldo insuficiente para esta apuesta.")

    new_balance = round(fresh_user["balance"] - total_stake, 2)
    cur.execute("UPDATE users SET balance = ? WHERE id = ?", (new_balance, user["id"]))

    now_label = datetime.now().strftime("%d/%m · %H:%M")

    if data.mode == "combinada":
        total_odds = 1.0
        for s in data.selections:
            total_odds *= s.odds
        total_odds = round(total_odds, 2)
        potential_payout = round(total_stake * total_odds, 2)
        bet_id = f"BET-{secrets.randbelow(9000) + 1000}"
        cur.execute(
            """
            INSERT INTO bets (id, user_id, season_id, mode, stake, total_odds, potential_payout, status, selections_json, created_at)
            VALUES (?, ?, ?, 'combinada', ?, ?, ?, 'pending', ?, ?)
            """,
            (
                bet_id,
                user["id"],
                season,
                total_stake,
                total_odds,
                potential_payout,
                json.dumps([s.model_dump() for s in data.selections], ensure_ascii=False),
                now_label,
            ),
        )
    else:
        for s in data.selections:
            bet_id = f"BET-{secrets.randbelow(9000) + 1000}"
            stake_each = round(data.stake, 2)
            odds_val = round(s.odds, 2)
            potential_payout = round(stake_each * odds_val, 2)
            cur.execute(
                """
                INSERT INTO bets (id, user_id, season_id, mode, stake, total_odds, potential_payout, status, selections_json, created_at)
                VALUES (?, ?, ?, 'simple', ?, ?, ?, 'pending', ?, ?)
                """,
                (
                    bet_id,
                    user["id"],
                    season,
                    stake_each,
                    odds_val,
                    potential_payout,
                    json.dumps([s.model_dump()], ensure_ascii=False),
                    now_label,
                ),
            )

    conn.commit()
    conn.close()
    return {"balance": new_balance, "charged": total_stake}


@app.post("/api/bets/sync")
def sync_pending_bets():
    """Comprueba todas las apuestas pendientes contra ESPN y liquida las finalizadas."""
    espn_map = fetch_espn_events_map()
    conn = get_db()
    cur = conn.cursor()

    pending = cur.execute(
        "SELECT id, user_id, potential_payout, selections_json FROM bets WHERE status = 'pending'"
    ).fetchall()

    settled_count = 0
    for b in pending:
        selections = json.loads(b["selections_json"])
        results = []
        for s in selections:
            ev_id = s.get("eventId")
            ev_info = espn_map.get(ev_id) if ev_id else None
            if not ev_info:
                results.append(None)
                continue
            results.append(evaluate_selection(s, ev_info))

        # Si alguna selección falló, toda la apuesta (simple o combinada) está perdida
        if False in results:
            cur.execute("UPDATE bets SET status = 'lost' WHERE id = ?", (b["id"],))
            settled_count += 1
        # Si todas las selecciones están acertadas (sin None), la apuesta está ganada
        elif all(r is True for r in results) and len(results) > 0:
            cur.execute("UPDATE bets SET status = 'won' WHERE id = ?", (b["id"],))
            cur.execute(
                "UPDATE users SET balance = ROUND(balance + ?, 2) WHERE id = ?",
                (b["potential_payout"], b["user_id"]),
            )
            settled_count += 1

    conn.commit()
    conn.close()
    return {"settled": settled_count}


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