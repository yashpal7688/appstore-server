// Signaling server: har room me 1 host (dada) + 1 controller (aap).
// Naya host/controller aaye to purana (aksar half-dead connection) hata diya jata hai.
const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("dadahelp signaling ok");
});
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });
const rooms = new Map(); // room -> { host, controller }
const j = (o) => JSON.stringify(o);
const otherOf = (role) => (role === "host" ? "controller" : "host");
const safeSend = (ws, o) => { if (ws && ws.readyState === 1) ws.send(typeof o === "string" ? o : j(o)); };

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.on("pong", () => (ws.isAlive = true));

  ws.on("message", (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    if (m.type === "join") {
      const room = String(m.room || "").slice(0, 64);
      const role = m.role === "host" ? "host" : m.role === "controller" ? "controller" : null;
      if (room.length < 6 || !role) return;

      const slot = rooms.get(room) ?? { host: null, controller: null };
      rooms.set(room, slot);

      const old = slot[role];
      if (old && old !== ws) {
        old.room = null;          // uska close event peer-left na bheje
        safeSend(old, { type: "replaced" });
        try { old.terminate(); } catch {}
      }
      slot[role] = ws;
      ws.room = room;
      ws.role = role;

      const other = slot[otherOf(role)];
      safeSend(ws, { type: "peers", count: other ? 1 : 0 });
      safeSend(other, { type: "peer-joined" });
      return;
    }

    if (!ws.room || !ws.role) return;
    const slot = rooms.get(ws.room);
    safeSend(slot?.[otherOf(ws.role)], raw.toString());
  });

  ws.on("close", () => {
    if (!ws.room || !ws.role) return;
    const slot = rooms.get(ws.room);
    if (!slot || slot[ws.role] !== ws) return;
    slot[ws.role] = null;
    safeSend(slot[otherOf(ws.role)], { type: "peer-left" });
    if (!slot.host && !slot.controller) rooms.delete(ws.room);
  });
});

setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

server.listen(PORT, () => console.log("Signaling server chal raha hai, port", PORT));
