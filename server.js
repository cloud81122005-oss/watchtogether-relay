const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = process.env.PORT || 10000;

const users = new Map();
const offlineInbox = new Map();
const rooms = new Map();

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
  if (!offlineInbox.has(code)) offlineInbox.set(code, []);
  const q = offlineInbox.get(code);
  q.push(payloadObj);
  if (q.length > 50) q.shift();
  return false;
}

function projectedPositionMs(pb, nowMs) {
  if (pb.playbackState !== "PLAYING" || !pb.serverTimestampMs) {
    return Math.max(0, Math.round(pb.positionMs || 0));
  }
  const anchor = pb.scheduledExecutionTimestampMs > 0 ? pb.scheduledExecutionTimestampMs : pb.serverTimestampMs;
  const elapsed = Math.max(0, nowMs - anchor);
  return Math.max(0, Math.round(pb.positionMs + elapsed * (pb.playbackRate || 1.0)));
}

function serializeSnapshot(room, nowMs = Date.now()) {
  const pb = room.playback;
  return {
    type: "sync_snapshot",
    roomId: room.roomCode,
    roomCode: room.roomCode,
    mediaId: pb.mediaId || "",
    mediaType: pb.mediaType || "YOUTUBE",
    contentHash: pb.contentHash || "",
    fileSizeBytes: pb.fileSizeBytes || 0,
    durationMs: pb.durationMs || 0,
    playbackState: pb.playbackState || "IDLE",
    positionMs: projectedPositionMs(pb, nowMs),
    playbackRate: pb.playbackRate || 1.0,
    sequenceNumber: pb.sequenceNumber || 0,
    hostId: room.hostId,
    hostEpoch: pb.hostEpoch || 1,
    serverTimestampMs: nowMs,
    scheduledExecutionTimestampMs: pb.scheduledExecutionTimestampMs || nowMs
  };
}

function serializeRoom(room) {
  const nowMs = Date.now();
  const seatsArr = [];
  for (let i = 1; i <= 12; i++) {
    const s = room.seats.get(i);
    if (s) seatsArr.push(s);
  }
  const livePosMs = projectedPositionMs(room.playback, nowMs);
  return {
    type: "room_state_sync",
    roomCode: room.roomCode,
    roomName: room.name,
    hostId: room.hostId,
    hostEpoch: room.playback.hostEpoch,
    sequenceNumber: room.playback.sequenceNumber,
    roomMode: room.roomMode,
    blockRecording: !!room.blockRecording,
    youtubeVideoId: room.playback.mediaType === "YOUTUBE" ? room.playback.mediaId : "",
    videoTitle: room.videoTitle || "Watch Party",
    positionSec: livePosMs / 1000.0,
    isPlaying: room.playback.playbackState === "PLAYING",
    isLocalFile: room.playback.mediaType !== "YOUTUBE",
    contentHash: room.playback.contentHash || "",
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

function scheduleRoomCleanup(room) {
  if (room.cleanupTimer) clearTimeout(room.cleanupTimer);
  room.cleanupTimer = setTimeout(() => {
    if (room.clients.size === 0) {
      rooms.delete(room.roomCode);
    }
  }, 30000);
}

const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  if (req.url === "/health" || req.url === "/") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      status: "ok",
      service: "WatchTogether Render Relay v6.5 (Sync + Spatial Reactions)",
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
        occupantCount: Math.max(1, r.seats.size)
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
    const t1 = Date.now();

    // 0. NTP Clock Sync Ping/Pong
    if (type === "clock_ping") {
      sendJson(ws, {
        type: "clock_pong",
        t0: Number(msg.clientSendMs || 0),
        t1,
        t2: Date.now()
      });
      return;
    }

    // 1. Register user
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
        colorHex: msg.colorHex || 0xFF38BDF8
      });
      sendJson(ws, { type: "registered", userCode: code, onlineUsers: users.size });
      const queued = offlineInbox.get(code);
      if (queued && queued.length > 0) {
        for (const item of queued) sendJson(ws, item);
        offlineInbox.delete(code);
      }
      return;
    }

    // 2. Social / DMs / Invites / WebRTC Signaling Relay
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

    if (type === "webrtc_offer" || type === "webrtc_answer" || type === "webrtc_ice") {
      const room = rooms.get(String(msg.roomCode || ws.roomCode || "").trim().toUpperCase());
      if (!room) return;
      broadcastRoom(room, msg, ws);
      return;
    }

    // 3. Create Room (or Reclaim Room on Host Reconnect)
    if (type === "create_room") {
      const code = String(msg.roomCode || "").trim().toUpperCase();
      if (!code) return;
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        rooms.get(ws.roomCode).clients.delete(ws);
      }
      const existing = rooms.get(code);
      if (existing && existing.hostId === (msg.hostId || ws.userId)) {
        if (existing.cleanupTimer) clearTimeout(existing.cleanupTimer);
        existing.clients.add(ws);
        ws.roomCode = code;
        sendJson(ws, serializeRoom(existing));
        sendJson(ws, serializeSnapshot(existing));
        return;
      }
      const now = Date.now();
      const room = {
        roomCode: code,
        name: msg.roomName || `Room ${code}`,
        hostId: msg.hostId || ws.userId,
        hostCode: ws.userCode,
        roomMode: msg.roomMode || "VOICE_AND_MOVIE|10",
        blockRecording: !!msg.blockRecording,
        videoTitle: msg.videoTitle || "Watch Party",
        playback: {
          mediaId: msg.youtubeVideoId || "",
          mediaType: msg.isLocalFile ? "LOCAL_SHARED" : "YOUTUBE",
          contentHash: "",
          fileSizeBytes: 0,
          durationMs: 0,
          playbackState: msg.isPlaying ? "PLAYING" : "IDLE",
          positionMs: Math.round((msg.positionSec || 0) * 1000),
          playbackRate: 1.0,
          sequenceNumber: 1,
          hostEpoch: 1,
          serverTimestampMs: now,
          scheduledExecutionTimestampMs: now
        },
        seats: new Map(),
        clients: new Set([ws]),
        cleanupTimer: null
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
      sendJson(ws, serializeSnapshot(room, now));
      return;
    }

    // 4. Join Room (Late Joiner receives live projected snapshot!)
    if (type === "join_room") {
      const code = String(msg.roomCode || "").trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        sendJson(ws, { type: "room_error", roomCode: code, message: `Room ${code} not found. Ask Host to create the room first.` });
        return;
      }
      if (room.cleanupTimer) clearTimeout(room.cleanupTimer);
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        rooms.get(ws.roomCode).clients.delete(ws);
      }
      room.clients.add(ws);
      ws.roomCode = code;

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
      broadcastRoom(room, serializeRoom(room));
      sendJson(ws, serializeSnapshot(room));
      return;
    }

    // 5. Authoritative Playback Commands (v6.4)
    if (type === "playback_command") {
      const code = String(msg.roomCode || msg.roomId || ws.roomCode || "").trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) return;
      const cmd = String(msg.command || "").toUpperCase();
      const now = Date.now();
      const pb = room.playback;

      if (cmd === "SYNC_REQUEST" || cmd === "MEDIA_READY") {
        sendJson(ws, serializeSnapshot(room, now));
        return;
      }
      if (cmd === "MEDIA_ERROR") {
        broadcastRoom(room, { type: "chat_msg", roomCode: code, senderName: "Sync", text: `Media error reported by ${ws.userCode || "member"}` });
        return;
      }

      // Host-only authority validation
      const senderUid = msg.senderUserId || ws.userId;
      if (senderUid !== room.hostId) {
        sendJson(ws, { type: "sync_rejected", reason: "Unauthorized: only Host controls playback" });
        return;
      }
      const reqEpoch = Number(msg.hostEpoch || pb.hostEpoch);
      if (reqEpoch < pb.hostEpoch) {
        sendJson(ws, { type: "sync_rejected", reason: "Stale host epoch" });
        return;
      }
      if (cmd === "HOST_TRANSFER" && msg.newHostId) {
        room.hostId = String(msg.newHostId);
        pb.hostEpoch += 1;
        pb.sequenceNumber += 1;
        pb.serverTimestampMs = now;
        broadcastRoom(room, serializeRoom(room));
        broadcastRoom(room, serializeSnapshot(room, now));
        return;
      }

      if (cmd === "LOAD_MEDIA" || cmd === "CHANGE_VIDEO") {
        pb.mediaId = String(msg.mediaId || "");
        pb.mediaType = String(msg.mediaType || "YOUTUBE");
        pb.contentHash = String(msg.contentHash || "");
        pb.fileSizeBytes = Number(msg.fileSizeBytes || 0);
        pb.durationMs = Number(msg.durationMs || 0);
        if (msg.videoTitle) room.videoTitle = String(msg.videoTitle);
        pb.positionMs = Number(msg.positionMs || 0);
        pb.playbackState = msg.playbackState || "PAUSED";
      } else if (cmd === "PLAY" || cmd === "RESUME") {
        pb.positionMs = Number(msg.positionMs ?? projectedPositionMs(pb, now));
        pb.playbackState = "PLAYING";
      } else if (cmd === "PAUSE") {
        pb.positionMs = Number(msg.positionMs ?? projectedPositionMs(pb, now));
        pb.playbackState = "PAUSED";
      } else if (cmd === "SEEK") {
        pb.positionMs = Math.max(0, Number(msg.positionMs || 0));
      } else if (cmd === "HEARTBEAT") {
        if (typeof msg.positionMs === "number") pb.positionMs = msg.positionMs;
      }

      pb.playbackRate = Number(msg.playbackRate || 1.0);
      pb.sequenceNumber += 1;
      pb.serverTimestampMs = now;
      pb.scheduledExecutionTimestampMs = (cmd === "PLAY" || cmd === "RESUME" || cmd === "SEEK") ? now + 200 : now;

      broadcastRoom(room, serializeSnapshot(room, now));
      return;
    }

    // 6. Legacy video_sync (backwards compatible)
    if (type === "video_sync") {
      const room = rooms.get(String(msg.roomCode || ws.roomCode || "").trim().toUpperCase());
      if (!room) return;
      if (ws.userId && room.hostId && ws.userId !== room.hostId) return;
      const now = Date.now();
      room.playback.mediaId = msg.youtubeVideoId || room.playback.mediaId;
      room.playback.mediaType = msg.isLocalFile ? "LOCAL_STREAM" : "YOUTUBE";
      room.playback.positionMs = Math.round((typeof msg.positionSec === "number" ? msg.positionSec : room.playback.positionMs / 1000) * 1000);
      room.playback.playbackState = msg.isPlaying ? "PLAYING" : "PAUSED";
      room.playback.sequenceNumber += 1;
      room.playback.serverTimestampMs = now;
      room.playback.scheduledExecutionTimestampMs = now + 180;
      if (msg.videoTitle) room.videoTitle = msg.videoTitle;
      broadcastRoom(room, {
        type: "video_sync",
        roomCode: room.roomCode,
        youtubeVideoId: room.playback.mediaId,
        videoTitle: room.videoTitle,
        positionSec: room.playback.positionMs / 1000.0,
        isPlaying: room.playback.playbackState === "PLAYING",
        isLocalFile: room.playback.mediaType !== "YOUTUBE"
      }, ws);
      broadcastRoom(room, serializeSnapshot(room, now));
      return;
    }

    // 7. Seat Update
    if (type === "seat_update") {
      const room = rooms.get(String(msg.roomCode || ws.roomCode || "").trim().toUpperCase());
      if (!room) return;
      const sn = Number(msg.seatNumber);
      if (sn >= 1 && sn <= 12) {
        if (!msg.userId) {
          if (msg.isLocked) room.seats.set(sn, { seatNumber: sn, userId: null, isLocked: true });
          else room.seats.delete(sn);
        } else {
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

    // 8. Host Moderation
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

    // 9. Chat, Legacy Emoji Bursts & Individual Avatar Reactions (REACTION_SENT / REACTION_EXPIRED)
    if (type === "REACTION_SENT") {
      const code = String(msg.room_id || msg.roomCode || ws.roomCode || "").trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) return;
      const senderUserId = String(msg.sender_user_id || ws.userId || "").trim();
      const emoji = String(msg.emoji || "").trim();
      if (!senderUserId || !emoji) return;
      const reactionId = String(msg.reaction_id || `${senderUserId}_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`);
      const payload = {
        type: "REACTION_SENT",
        room_id: code,
        roomCode: code,
        sender_user_id: senderUserId,
        emoji,
        reaction_id: reactionId,
        server_timestamp: Date.now()
      };
      broadcastRoom(room, payload, ws);
      return;
    }

    if (type === "REACTION_EXPIRED") {
      const code = String(msg.room_id || msg.roomCode || ws.roomCode || "").trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) return;
      if (msg.reaction_id) {
        broadcastRoom(room, { type: "REACTION_EXPIRED", room_id: code, reaction_id: String(msg.reaction_id) }, ws);
      }
      return;
    }

    if (type === "chat_msg" || type === "emoji_burst") {
      const room = rooms.get(String(msg.roomCode || ws.roomCode || "").trim().toUpperCase());
      if (!room) return;
      broadcastRoom(room, msg, ws);
      return;
    }

    // 10. Leave Room
    if (type === "leave_room") {
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        const room = rooms.get(ws.roomCode);
        room.clients.delete(ws);
        for (const [sn, s] of room.seats.entries()) {
          if (s.userId === ws.userId) room.seats.delete(sn);
        }
        if (room.clients.size === 0) scheduleRoomCleanup(room);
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
        if (s.userId === ws.userId && !s.isHost) room.seats.delete(sn);
      }
      if (room.clients.size === 0) scheduleRoomCleanup(room);
      else broadcastRoom(room, serializeRoom(room));
    }
  });
});

setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

server.listen(PORT, () => {
  console.log(`WatchTogether Render Relay v6.5 running on port ${PORT}`);
});
