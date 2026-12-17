import { DurableObject } from "cloudflare:workers";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("WebSocket upgrade required", { status: 426 });
      }
      const id = env.MATCHMAKER.idFromName("public-lobby");
      return env.MATCHMAKER.get(id).fetch(request);
    }
    return env.ASSETS.fetch(request);
  },
};

export class Matchmaker extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx = ctx;
    this.env = env;
  }

  async fetch(request) {
    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    this.ctx.acceptWebSocket(server);
    const id = crypto.randomUUID();
    server.serializeAttachment({ id, status: "idle", peerId: null });
    server.send(JSON.stringify({ type: "connected", id }));
    return new Response(null, { status: 101, webSocket: client });
  }

  sockets() {
    return this.ctx.getWebSockets();
  }

  socketById(id) {
    return this.sockets().find((ws) => ws.deserializeAttachment()?.id === id);
  }

  send(ws, data) {
    try {
      if (ws?.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
    } catch {}
  }

  async webSocketMessage(ws, raw) {
    let data;
    try {
      data = JSON.parse(raw);
    } catch {
      return this.send(ws, { type: "error", message: "メッセージを読み取れませんでした。" });
    }

    const state = ws.deserializeAttachment() || {};
    
if (data.type === "join") {
  if (state.status === "paired") return;

  state.status = "queued";
  state.peerId = null;

  // プロフィール情報を保存
  state.name = String(data.name || "匿名").slice(0, 30);
  state.favoriteActor = String(data.favoriteActor || "").slice(0, 50);

  ws.serializeAttachment(state);
  this.tryMatch(ws);
  return;
}


    if (data.type === "next") {
      this.endPair(ws, "next");
      const current = ws.deserializeAttachment() || state;
      current.status = "queued";
      current.peerId = null;
      ws.serializeAttachment(current);
      this.send(ws, { type: "searching" });
      this.tryMatch(ws);
      return;
    }

    if (data.type === "leave") {
      this.endPair(ws, "leave");
      const current = ws.deserializeAttachment() || state;
      current.status = "idle";
      current.peerId = null;
      ws.serializeAttachment(current);
      this.send(ws, { type: "left" });
      return;
    }

if (data.type === "typing") {
  if (state.status !== "paired" || !state.peerId) return;

  const peer = this.socketById(state.peerId);
  if (peer) {
    this.send(peer, {
      type: "typing",
      isTyping: Boolean(data.isTyping),
    });
  }
  return;
}

    if (data.type === "message") {
      const text = String(data.text || "").trim();
      if (!text || text.length > 500) return;
      if (state.status !== "paired" || !state.peerId) {
        return this.send(ws, { type: "error", message: "まだ相手と接続していません。" });
      }
      const peer = this.socketById(state.peerId);
      if (!peer) {
        this.endPair(ws, "disconnect");
        return;
      }
      this.send(peer, { type: "message", text, from: "peer", at: Date.now() });
      this.send(ws, { type: "message", text, from: "self", at: Date.now() });
      return;
    }

    if (data.type === "report") {
      const reason = String(data.reason || "その他").slice(0, 100);
      await this.ctx.storage.put(`report:${Date.now()}:${crypto.randomUUID()}`, {
        reason,
        reportedAt: new Date().toISOString(),
      });
      this.send(ws, { type: "reported" });
    }
  }

  tryMatch(ws) {
    const own = ws.deserializeAttachment();
    if (!own || own.status !== "queued") return;
    const waiting = this.sockets().filter((candidate) => {
      if (candidate === ws || candidate.readyState !== WebSocket.OPEN) return false;
      const a = candidate.deserializeAttachment();
      return a?.status === "queued";
    });
    if (!waiting.length) {
      this.send(ws, { type: "searching" });
      return;
    }
    const peer = waiting[Math.floor(Math.random() * waiting.length)];
    const other = peer.deserializeAttachment();
    own.status = "paired";
    own.peerId = other.id;
    other.status = "paired";
    other.peerId = own.id;
    ws.serializeAttachment(own);
    peer.serializeAttachment(other);
    const matchId = crypto.randomUUID();
    
this.send(ws, {
  type: "matched",
  matchId,
  peer: {
    name: other.name || "匿名",
    favoriteActor: other.favoriteActor || "",
  },
});

this.send(peer, {
  type: "matched",
  matchId,
  peer: {
    name: own.name || "匿名",
    favoriteActor: own.favoriteActor || "",
  },
});

  }

  endPair(ws, reason) {
    const own = ws.deserializeAttachment() || {};
    if (own.peerId) {
      const peer = this.socketById(own.peerId);
      if (peer) {
        const other = peer.deserializeAttachment() || {};
        other.status = "idle";
        other.peerId = null;
        peer.serializeAttachment(other);
        this.send(peer, { type: "ended", reason });
      }
    }
    own.status = "idle";
    own.peerId = null;
    ws.serializeAttachment(own);
  }

  async webSocketClose(ws) {
    this.endPair(ws, "disconnect");
  }

  async webSocketError(ws) {
    this.endPair(ws, "disconnect");
  }
}
