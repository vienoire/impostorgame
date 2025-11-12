from fastapi import FastAPI, APIRouter, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from dotenv import load_dotenv
from motor.motor_asyncio import AsyncIOMotorClient
from pydantic import BaseModel, Field
from typing import List, Optional, Dict
from datetime import datetime, timezone
import os
import logging
import random
import string
from pathlib import Path
from game_data import IMPOSTER_QUESTIONS, SCAPEGOAT_WORDS

ROOT_DIR = Path(__file__).parent
load_dotenv(ROOT_DIR / '.env')

# MongoDB connection
mongo_url = os.environ['MONGO_URL']
client = AsyncIOMotorClient(mongo_url)
db = client[os.environ['DB_NAME']]

# Create the main app
app = FastAPI()
api_router = APIRouter(prefix="/api")

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# WebSocket connection manager
class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, List[WebSocket]] = {}

    async def connect(self, websocket: WebSocket, room_code: str):
        await websocket.accept()
        if room_code not in self.active_connections:
            self.active_connections[room_code] = []
        self.active_connections[room_code].append(websocket)

    def disconnect(self, websocket: WebSocket, room_code: str):
        if room_code in self.active_connections:
            self.active_connections[room_code].remove(websocket)
            if not self.active_connections[room_code]:
                del self.active_connections[room_code]

    async def broadcast(self, message: dict, room_code: str):
        if room_code in self.active_connections:
            for connection in self.active_connections[room_code]:
                try:
                    await connection.send_json(message)
                except:
                    pass

manager = ConnectionManager()

# Models
class Player(BaseModel):
    id: str
    name: str
    is_host: bool = False
    role: Optional[str] = None  # "imposter", "scapegoat", "regular"
    answer: Optional[str] = None

class GameRoom(BaseModel):
    code: str
    game_type: str  # "imposter" or "scapegoat"
    status: str = "waiting"  # waiting, playing, ended
    players: List[Player] = []
    host_id: str
    current_round: int = 0
    question_regular: Optional[str] = None
    question_imposter: Optional[str] = None
    word_regular: Optional[str] = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

class CreateGameRequest(BaseModel):
    game_type: str
    player_name: str

class JoinGameRequest(BaseModel):
    code: str
    player_name: str

class StartGameRequest(BaseModel):
    code: str

class SubmitAnswerRequest(BaseModel):
    code: str
    player_id: str
    answer: str

class EndRoundRequest(BaseModel):
    code: str

class ContinueGameRequest(BaseModel):
    code: str

def generate_code() -> str:
    """Generate a unique 6-digit game code"""
    return ''.join(random.choices(string.digits, k=6))

def assign_roles_imposter(players: List[Player]) -> List[Player]:
    """Assign imposter roles (0, 1, or 2 imposters)"""
    num_players = len(players)
    if num_players < 3:
        num_imposters = 0
    elif num_players <= 5:
        num_imposters = random.choice([0, 1])
    else:
        num_imposters = random.choice([0, 1, 1, 2])  # Weighted towards 1
    
    # Reset all roles
    for player in players:
        player.role = "regular"
        player.answer = None
    
    # Assign imposters
    if num_imposters > 0:
        imposters = random.sample(players, num_imposters)
        for imposter in imposters:
            imposter.role = "imposter"
    
    return players

def assign_roles_scapegoat(players: List[Player]) -> List[Player]:
    """Assign scapegoat role (0 or 1 scapegoat)"""
    num_players = len(players)
    has_scapegoat = random.choice([True, False]) if num_players >= 3 else False
    
    # Reset all roles
    for player in players:
        player.role = "regular"
        player.answer = None
    
    # Assign scapegoat
    if has_scapegoat:
        scapegoat = random.choice(players)
        scapegoat.role = "scapegoat"
    
    return players

# API Endpoints
@api_router.post("/games/create")
async def create_game(request: CreateGameRequest):
    """Create a new game room"""
    code = generate_code()
    
    # Ensure unique code
    while await db.game_rooms.find_one({"code": code}):
        code = generate_code()
    
    player_id = ''.join(random.choices(string.ascii_letters + string.digits, k=10))
    host_player = Player(
        id=player_id,
        name=request.player_name,
        is_host=True
    )
    
    game_room = GameRoom(
        code=code,
        game_type=request.game_type,
        players=[host_player],
        host_id=player_id
    )
    
    await db.game_rooms.insert_one(game_room.model_dump())
    
    return {
        "code": code,
        "player_id": player_id,
        "game_type": request.game_type
    }

@api_router.post("/games/join")
async def join_game(request: JoinGameRequest):
    """Join an existing game room"""
    game = await db.game_rooms.find_one({"code": request.code})
    
    if not game:
        raise HTTPException(status_code=404, detail="Game not found")
    
    if game["status"] != "waiting":
        raise HTTPException(status_code=400, detail="Game already started")
    
    if len(game["players"]) >= 10:
        raise HTTPException(status_code=400, detail="Game is full")
    
    player_id = ''.join(random.choices(string.ascii_letters + string.digits, k=10))
    new_player = Player(
        id=player_id,
        name=request.player_name,
        is_host=False
    )
    
    await db.game_rooms.update_one(
        {"code": request.code},
        {"$push": {"players": new_player.model_dump()}}
    )
    
    # Notify all players
    await manager.broadcast({
        "type": "player_joined",
        "player": new_player.model_dump()
    }, request.code)
    
    return {
        "player_id": player_id,
        "game_type": game["game_type"]
    }

@api_router.get("/games/{code}")
async def get_game(code: str):
    """Get game room details"""
    game = await db.game_rooms.find_one({"code": code}, {"_id": 0})
    
    if not game:
        raise HTTPException(status_code=404, detail="Game not found")
    
    return game

@api_router.get("/games/{code}/players")
async def get_players(code: str):
    """Get all players in a game room"""
    game = await db.game_rooms.find_one({"code": code}, {"_id": 0})
    
    if not game:
        raise HTTPException(status_code=404, detail="Game not found")
    
    return {"players": game["players"]}

@api_router.post("/games/start")
async def start_game(request: StartGameRequest):
    """Start the game"""
    game = await db.game_rooms.find_one({"code": request.code})
    
    if not game:
        raise HTTPException(status_code=404, detail="Game not found")
    
    if game["status"] != "waiting":
        raise HTTPException(status_code=400, detail="Game already started")
    
    players = [Player(**p) for p in game["players"]]
    
    if game["game_type"] == "imposter":
        # Assign roles and get questions
        players = assign_roles_imposter(players)
        question_pair = random.choice(IMPOSTER_QUESTIONS)
        
        await db.game_rooms.update_one(
            {"code": request.code},
            {
                "$set": {
                    "status": "playing",
                    "players": [p.model_dump() for p in players],
                    "question_regular": question_pair[0],
                    "question_imposter": question_pair[1],
                    "current_round": game["current_round"] + 1
                }
            }
        )
        
        # Send individual questions to each player
        for player in players:
            question = question_pair[1] if player.role == "imposter" else question_pair[0]
            await manager.broadcast({
                "type": "game_started",
                "player_id": player.id,
                "question": question,
                "role": player.role
            }, request.code)
    
    else:  # scapegoat
        players = assign_roles_scapegoat(players)
        word = random.choice(SCAPEGOAT_WORDS)
        
        await db.game_rooms.update_one(
            {"code": request.code},
            {
                "$set": {
                    "status": "playing",
                    "players": [p.model_dump() for p in players],
                    "word_regular": word,
                    "current_round": game["current_round"] + 1
                }
            }
        )
        
        # Send words to each player
        for player in players:
            player_word = "scapegoat" if player.role == "scapegoat" else word
            await manager.broadcast({
                "type": "game_started",
                "player_id": player.id,
                "word": player_word,
                "role": player.role
            }, request.code)
    
    return {"message": "Game started"}

@api_router.post("/games/answer")
async def submit_answer(request: SubmitAnswerRequest):
    """Submit answer for imposter game"""
    game = await db.game_rooms.find_one({"code": request.code})
    
    if not game:
        raise HTTPException(status_code=404, detail="Game not found")
    
    # Update player's answer
    players = game["players"]
    for player in players:
        if player["id"] == request.player_id:
            player["answer"] = request.answer
            break
    
    await db.game_rooms.update_one(
        {"code": request.code},
        {"$set": {"players": players}}
    )
    
    return {"message": "Answer submitted"}

@api_router.post("/games/end")
async def end_round(request: EndRoundRequest):
    """End the current round and reveal roles"""
    game = await db.game_rooms.find_one({"code": request.code})
    
    if not game:
        raise HTTPException(status_code=404, detail="Game not found")
    
    await db.game_rooms.update_one(
        {"code": request.code},
        {"$set": {"status": "ended"}}
    )
    
    # Broadcast results
    imposters = [p for p in game["players"] if p.get("role") in ["imposter", "scapegoat"]]
    
    await manager.broadcast({
        "type": "round_ended",
        "imposters": imposters,
        "all_players": game["players"]
    }, request.code)
    
    return {"imposters": imposters}

@api_router.post("/games/continue")
async def continue_game(request: ContinueGameRequest):
    """Continue to next round"""
    game = await db.game_rooms.find_one({"code": request.code})
    
    if not game:
        raise HTTPException(status_code=404, detail="Game not found")
    
    players = [Player(**p) for p in game["players"]]
    
    if game["game_type"] == "imposter":
        players = assign_roles_imposter(players)
        question_pair = random.choice(IMPOSTER_QUESTIONS)
        
        await db.game_rooms.update_one(
            {"code": request.code},
            {
                "$set": {
                    "status": "playing",
                    "players": [p.model_dump() for p in players],
                    "question_regular": question_pair[0],
                    "question_imposter": question_pair[1],
                    "current_round": game["current_round"] + 1
                }
            }
        )
        
        for player in players:
            question = question_pair[1] if player.role == "imposter" else question_pair[0]
            await manager.broadcast({
                "type": "new_round",
                "player_id": player.id,
                "question": question,
                "role": player.role
            }, request.code)
    
    else:  # scapegoat
        players = assign_roles_scapegoat(players)
        word = random.choice(SCAPEGOAT_WORDS)
        
        await db.game_rooms.update_one(
            {"code": request.code},
            {
                "$set": {
                    "status": "playing",
                    "players": [p.model_dump() for p in players],
                    "word_regular": word,
                    "current_round": game["current_round"] + 1
                }
            }
        )
        
        for player in players:
            player_word = "scapegoat" if player.role == "scapegoat" else word
            await manager.broadcast({
                "type": "new_round",
                "player_id": player.id,
                "word": player_word,
                "role": player.role
            }, request.code)
    
    return {"message": "New round started"}

# WebSocket endpoint
@app.websocket("/ws/{room_code}")
async def websocket_endpoint(websocket: WebSocket, room_code: str):
    await manager.connect(websocket, room_code)
    try:
        while True:
            data = await websocket.receive_text()
            # Keep connection alive
    except WebSocketDisconnect:
        manager.disconnect(websocket, room_code)

# Include router
app.include_router(api_router)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_credentials=True,
    allow_origins=os.environ.get('CORS_ORIGINS', '*').split(','),
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.on_event("shutdown")
async def shutdown_db_client():
    client.close()