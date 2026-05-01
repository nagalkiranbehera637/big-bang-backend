from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from typing import Dict, List, Set
import uuid

app = FastAPI()

class WaitingUser:
    def __init__(self, ws: WebSocket, interests: Set[str]):
        self.ws = ws
        self.id = str(uuid.uuid4())
        self.interests = interests

class ConnectionManager:
    def __init__(self):
        # A list to handle multiple waiting users safely
        self.waiting_users: List[WaitingUser] = []
        self.pairs: Dict[WebSocket, WebSocket] = {}
        
        # Remembers the last person a user talked to (prevents instant re-matches)
        self.last_partner: Dict[WebSocket, str] = {}

    async def connect(self, websocket: WebSocket, interests: Set[str]):
        await websocket.accept()
        
        new_user = WaitingUser(websocket, interests)
        partner_found = None
        
        # --- PHASE 1: Strict Interest Matching ---
        # Try to find someone who shares an interest AND wasn't their immediate last partner
        if new_user.interests:
            for potential in self.waiting_users:
                shared_interests = new_user.interests.intersection(potential.interests)
                not_recently_paired = (
                    self.last_partner.get(websocket) != potential.id and 
                    self.last_partner.get(potential.ws) != new_user.id
                )
                
                if shared_interests and not_recently_paired:
                    partner_found = potential
                    break

        # --- PHASE 2: Fallback Random Matching ---
        # If no interest match, find ANYONE who wasn't their immediate last partner
        if not partner_found:
            for potential in self.waiting_users:
                not_recently_paired = (
                    self.last_partner.get(websocket) != potential.id and 
                    self.last_partner.get(potential.ws) != new_user.id
                )
                if not_recently_paired:
                    partner_found = potential
                    break
                    
        # --- PHASE 3: The Edge Case ---
        # If the ONLY person waiting is the person they JUST skipped, pair them anyway 
        # (better than waiting forever if your app currently has low traffic)
        if not partner_found and len(self.waiting_users) > 0:
            partner_found = self.waiting_users[0]

        # --- EXECUTE PAIRING ---
        if partner_found:
            self.waiting_users.remove(partner_found)
            
            # Save the relationship
            self.pairs[websocket] = partner_found.ws
            self.pairs[partner_found.ws] = websocket
            
            # Update history to prevent future instant re-matches
            self.last_partner[websocket] = partner_found.id
            self.last_partner[partner_found.ws] = new_user.id
            
            # Send the pairing signals
            await websocket.send_json({"type": "paired", "initiator": False})
            await partner_found.ws.send_json({"type": "paired", "initiator": True})
        else:
            # Nobody available, add to waiting room
            self.waiting_users.append(new_user)
            await websocket.send_json({"type": "waiting"})

    def disconnect(self, websocket: WebSocket):
        # Remove from waiting room if they leave before pairing
        self.waiting_users = [u for u in self.waiting_users if u.ws != websocket]
        
        # Clean up memory
        if websocket in self.last_partner:
            del self.last_partner[websocket]
            
        if websocket in self.pairs:
            partner = self.pairs[websocket]
            del self.pairs[websocket]
            del self.pairs[partner]
            return partner
        return None

manager = ConnectionManager()

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, interests: str = ""):
    # Convert URL query param "coding,music" into a clean Python set: {"coding", "music"}
    user_interests = {i.strip().lower() for i in interests.split(",")} if interests else set()
    
    await manager.connect(websocket, user_interests)
    try:
        while True:
            data = await websocket.receive_text()
            if websocket in manager.pairs:
                partner = manager.pairs[websocket]
                await partner.send_text(data)
                
    except WebSocketDisconnect:
        partner = manager.disconnect(websocket)
        if partner:
            try:
                await partner.send_json({"type": "partner_disconnected"})
            except:
                pass