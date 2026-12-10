const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = process.env.PORT || 10000;

// In-memory authoritative state (fast, zero-latency, zero DB errors)
const users = new Map();          // userCode -> { ws, userId, userCode, displayName, initials, colorHex, activeRoomCode, activeRoomName }
const offlineInbox = new Map();   // userCode -> Array<object> (queues Friend Requests, DMs, Invites if user is offline!)
const rooms = new Map();          // roomCode -> { roomCode, name, hostId, hostCode, roomMode, blockRecording, video: { youtubeVideoId, title, positionSec, isPlaying, isLocalFile, updatedAt }, seats: Map<seatNum, seatObj>, clients: Set<ws> }

function sendJson(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function deliverToUser(targetCode, payloadObj) {
  const code = String(targetCode || "").trim().toUpperCase();
  if (!code) return false;
  const target = users.get(code);
  if (target && target.ws && target.ws.readyState === WebSocket.OPEN) {
    sendJson(target.ws, payloadObj);
    return true;
  }
  // Queue for offline delivery (max 50 messages per user)
  if (!offlineInbox.has(code)) offlineInbox.set(code, []);
  const q = offlineInbox.get(code);
  q.push(payloadObj);
  if (q.length > 50) q.shift();
  return false;
}

function serializeRoom(room) {
  const seatsArr = [];
  for (let i = 1; i <= 12; i++) {
    const s = room.seats.get(i);
    if (s) seatsArr.push(s);
  }
  return {
    type: "room_state_sync",
    roomCode: room.roomCode,
    roomName: room.name,
    hostId: room.hostId,
    roomMode: room.roomMode,
    blockRecording: !!room.blockRecording,
    youtubeVideoId: room.video.youtubeVideoId || "",
    videoTitle: room.video.title || "Watch Party",
    positionSec: room.video.positionSec || 0,
    isPlaying: !!room.video.isPlaying,
    isLocalFile: !!room.video.isLocalFile,
    seats: seatsArr
  };
}

function broadcastRoom(room, obj, excludeWs = null) {
  const data = JSON.stringify(obj);
  for (const client of room.clients) {
    if (client !== excludeWs && client.readyState === WebSocket.OPEN) {
      client.send(data);
    }
  }
}

function broadcastBinaryRoom(room, buffer, excludeWs = null) {
  for (const client of room.clients) {
    if (client !== excludeWs && client.readyState === WebSocket.OPEN) {
      client.send(buffer, { binary: true });
    }
  }
}

const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  if (req.url === "/health" || req.url === "/") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      status: "ok",
      service: "WatchTogether Render Relay v4.0",
      onlineUsers: users.size,
      activeRooms: rooms.size,
      uptimeSec: Math.floor(process.uptime())
    }));
    return;
  }
  if (req.url === "/rooms") {
    const list = [];
    for (const r of rooms.values()) {
      list.push({
        roomCode: r.roomCode,
        name: r.name,
        hostId: r.hostId,
        roomMode: r.roomMode,
        occupantCount: r.seats.size
      });
    }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ rooms: list }));
    return;
  }
  res.writeHead(404);
  res.end("Not Found");
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.userCode = null;
  ws.userId = null;
  ws.roomCode = null;

  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (raw, isBinary) => {
    // Binary frames = ultra-low-latency Local Movie chunks or 16kHz PCM Voice frames
    if (isBinary) {
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        broadcastBinaryRoom(rooms.get(ws.roomCode), raw, ws);
      }
      return;
    }

    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }

    const type = msg.type;

    // 1. Register user online & flush any queued offline Friend Requests / DMs / Invites
    if (type === "register_user") {
      const code = String(msg.userCode || "").trim().toUpperCase();
      if (!code) return;
      ws.userCode = code;
      ws.userId = msg.userId || code;
      users.set(code, {
        ws,
        userId: ws.userId,
        userCode: code,
        displayName: msg.displayName || "User",
        initials: msg.initials || "WT",
        colorHex: msg.colorHex || 0xFF38BDF8,
        activeRoomCode: ws.roomCode || null,
        activeRoomName: null
      });
      sendJson(ws, { type: "registered", userCode: code, onlineUsers: users.size });
      const queued = offlineInbox.get(code);
      if (queued && queued.length > 0) {
        for (const item of queued) sendJson(ws, item);
        offlineInbox.delete(code);
      }
      return;
    }

    // 2. Friend Request / Accept / Decline / DM / Room Invite / Presence
    if (
      type === "friend_request" ||
      type === "friend_accepted" ||
      type === "friend_declined" ||
      type === "dm_message" ||
      type === "presence_room"
    ) {
      const targetCode = String(msg.targetUserCode || "").trim().toUpperCase();
      if (!targetCode) return;
      const delivered = deliverToUser(targetCode, msg);
      sendJson(ws, { type: "delivery_ack", originalType: type, targetUserCode: targetCode, deliveredOnline: delivered });
      return;
    }

    // 3. Create or Host a Room
    if (type === "create_room") {
      const code = String(msg.roomCode || "").trim().toUpperCase();
      if (!code) return;
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        rooms.get(ws.roomCode).clients.delete(ws);
      }
      const room = {
        roomCode: code,
        name: msg.roomName || `Room ${code}`,
        hostId: msg.hostId || ws.userId,
        hostCode: ws.userCode,
        roomMode: msg.roomMode || "VOICE_AND_MOVIE",
        blockRecording: !!msg.blockRecording,
        video: {
          youtubeVideoId: msg.youtubeVideoId || "",
          title: msg.videoTitle || "Watch Party",
          positionSec: msg.positionSec || 0,
          isPlaying: !!msg.isPlaying,
          isLocalFile: false,
          updatedAt: Date.now()
        },
        seats: new Map(),
        clients: new Set([ws])
      };
      room.seats.set(1, {
        seatNumber: 1,
        userId: room.hostId,
        displayName: msg.hostName || "Host",
        initials: msg.hostInitials || "HS",
        colorHex: msg.hostColorHex || 0xFFFF3B6B,
        isHost: true,
        isMuted: false,
        isHostMuted: false,
        isLocked: false
      });
      rooms.set(code, room);
      ws.roomCode = code;
      sendJson(ws, serializeRoom(room));
      return;
    }

    // 4. Join an Existing Room by Room ID (Authoritative — returns error if room does not exist!)
    if (type === "join_room") {
      const code = String(msg.roomCode || "").trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        sendJson(ws, { type: "room_error", roomCode: code, message: `Room ${code} not found. Ask Host to create the room first.` });
        return;
      }
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        rooms.get(ws.roomCode).clients.delete(ws);
      }
      room.clients.add(ws);
      ws.roomCode = code;

      // Auto-assign first free seat (2..12) unless already seated
      let existingSeatNum = null;
      for (const [sn, s] of room.seats.entries()) {
        if (s.userId === msg.userId) { existingSeatNum = sn; break; }
      }
      if (existingSeatNum === null) {
        for (let i = 2; i <= 12; i++) {
          const cur = room.seats.get(i);
          if (!cur || (!cur.userId && !cur.isLocked)) {
            room.seats.set(i, {
              seatNumber: i,
              userId: msg.userId,
              displayName: msg.displayName || "Guest",
              initials: msg.initials || "GU",
              colorHex: msg.colorHex || 0xFF38BDF8,
              isHost: false,
              isMuted: false,
              isHostMuted: false,
              isLocked: false
            });
            break;
          }
        }
      }
      // Broadcast authoritative room state to EVERYONE (Host + Guest) immediately!
      broadcastRoom(room, serializeRoom(room));
      return;
    }

    // 5. Video Sync (YouTube Play/Pause/Seek/Change)
    if (type === "video_sync") {
      const room = rooms.get(String(msg.roomCode || ws.roomCode || "").trim().toUpperCase());
      if (!room) return;
      room.video = {
        youtubeVideoId: msg.youtubeVideoId || room.video.youtubeVideoId,
        title: msg.videoTitle || room.video.title,
        positionSec: typeof msg.positionSec === "number" ? msg.positionSec : room.video.positionSec,
        isPlaying: typeof msg.isPlaying === "boolean" ? msg.isPlaying : room.video.isPlaying,
        isLocalFile: !!msg.isLocalFile,
        updatedAt: Date.now()
      };
      broadcastRoom(room, { type: "video_sync", ...room.video, roomCode: room.roomCode }, ws);
      return;
    }

    // 6. Seat Update (Sit, Leave, Lock, Self-Mute)
    if (type === "seat_update") {
      const room = rooms.get(String(msg.roomCode || ws.roomCode || "").trim().toUpperCase());
      if (!room) return;
      const sn = Number(msg.seatNumber);
      if (sn >= 1 && sn <= 12) {
        if (!msg.userId) {
          if (msg.isLocked) {
            room.seats.set(sn, { seatNumber: sn, userId: null, isLocked: true });
          } else {
            room.seats.delete(sn);
          }
        } else {
          // Remove user from any previous seat
          for (const [k, v] of room.seats.entries()) {
            if (v.userId === msg.userId && k !== sn) room.seats.delete(k);
          }
          room.seats.set(sn, {
            seatNumber: sn,
            userId: msg.userId,
            displayName: msg.displayName || "User",
            initials: msg.initials || "WT",
            colorHex: msg.colorHex || 0xFF38BDF8,
            isHost: !!msg.isHost,
            isMuted: !!msg.isMuted,
            isHostMuted: !!msg.isHostMuted,
            isLocked: !!msg.isLocked
          });
        }
        broadcastRoom(room, serializeRoom(room));
      }
      return;
    }

    // 7. Host Moderation (Remote MUTE / UNMUTE / KICK)
    if (type === "host_moderation") {
      const room = rooms.get(String(msg.roomCode || ws.roomCode || "").trim().toUpperCase());
      if (!room) return;
      const targetUid = msg.targetUserId;
      const action = msg.action;
      for (const [sn, s] of room.seats.entries()) {
        if (s.userId === targetUid || sn === Number(msg.seatNumber)) {
          if (action === "MUTE") { s.isMuted = true; s.isHostMuted = true; }
          else if (action === "UNMUTE") { s.isMuted = false; s.isHostMuted = false; }
          else if (action === "KICK") { room.seats.delete(sn); }
        }
      }
      broadcastRoom(room, msg);
      broadcastRoom(room, serializeRoom(room));
      return;
    }

    // 8. Live Room Chat & Emoji Bursts
    if (type === "chat_msg" || type === "emoji_burst") {
      const room = rooms.get(String(msg.roomCode || ws.roomCode || "").trim().toUpperCase());
      if (!room) return;
      broadcastRoom(room, msg, ws);
      return;
    }

    // 9. Leave Room
    if (type === "leave_room") {
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        const room = rooms.get(ws.roomCode);
        room.clients.delete(ws);
        for (const [sn, s] of room.seats.entries()) {
          if (s.userId === ws.userId) room.seats.delete(sn);
        }
        if (room.clients.size === 0) rooms.delete(ws.roomCode);
        else broadcastRoom(room, serializeRoom(room));
      }
      ws.roomCode = null;
      return;
    }
  });

  ws.on("close", () => {
    if (ws.userCode && users.get(ws.userCode)?.ws === ws) {
      users.delete(ws.userCode);
    }
    if (ws.roomCode && rooms.has(ws.roomCode)) {
      const room = rooms.get(ws.roomCode);
      room.clients.delete(ws);
      for (const [sn, s] of room.seats.entries()) {
        if (s.userId === ws.userId) room.seats.delete(sn);
      }
      if (room.clients.size === 0) rooms.delete(ws.roomCode);
      else broadcastRoom(room, serializeRoom(room));
    }
  });
});

// Keepalive ping every 25s (prevents Render idle disconnect)
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

server.listen(PORT, () => {
  console.log(`WatchTogether Render Relay v4.0 running on port ${PORT}`);
});
