#!/usr/bin/env node
"use strict";
/**
 * BadBoysMC - agent automatycznych dostaw (Node.js 18+, zero zależności).
 *
 * Pobiera komendy z kolejki sklepu (https://badboysmc.pl/api/public/mc/queue),
 * wykonuje je przez RCON na serwerze Minecraft i potwierdza wykonanie.
 *
 * Konfiguracja przez zmienne środowiskowe:
 *   SITE_URL          np. https://badboysmc.pl
 *   MC_DELIVERY_TOKEN token z panelu admina
 *   RCON_HOST         np. 127.0.0.1
 *   RCON_PORT         np. 25575
 *   RCON_PASSWORD     hasło RCON z server.properties
 *   POLL_SECONDS      co ile sekund odpytywać kolejkę (domyślnie 20)
 *   BATCH             ile komend na raz (domyślnie 25)
 */

const net = require("net");

const SITE_URL = (process.env.SITE_URL || "https://badboysmc.pl").replace(/\/$/, "");
const TOKEN = process.env.MC_DELIVERY_TOKEN || "";
const RCON_HOST = process.env.RCON_HOST || "127.0.0.1";
const RCON_PORT = parseInt(process.env.RCON_PORT || "25575", 10);
const RCON_PASSWORD = process.env.RCON_PASSWORD || "";
const POLL_SECONDS = parseInt(process.env.POLL_SECONDS || "20", 10);
const BATCH = parseInt(process.env.BATCH || "25", 10);
const QUEUE_URL = `${SITE_URL}/api/public/mc/queue`;

class Rcon {
  constructor(host, port, password, timeout = 10000) {
    this.host = host;
    this.port = port;
    this.password = password;
    this.timeout = timeout;
    this.socket = null;
    this.buffer = null;
    this.requestId = 0;
    this.pending = new Map();
    this.authResolver = null;
    this.connected = false;
  }

  connect() {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.socket?.destroy();
        reject(new Error("RCON connection timeout"));
      }, this.timeout);

      this.socket = net.createConnection({ host: this.host, port: this.port }, () => {
        clearTimeout(timer);
        this._auth().then(resolve).catch(reject);
      });

      this.socket.on("data", (data) => this._handleData(data));
      this.socket.on("error", (err) => {
        clearTimeout(timer);
        this._rejectAll(err);
        reject(err);
      });
      this.socket.on("close", () => {
        this.connected = false;
        this._rejectAll(new Error("RCON connection closed"));
      });
    });
  }

  _rejectAll(err) {
    if (this.authResolver) {
      this.authResolver.reject(err);
      this.authResolver = null;
    }
    for (const p of this.pending.values()) p.reject(err);
    this.pending.clear();
  }

  async _auth() {
    const resp = await this._sendPacket(3, this.password, true);
    if (resp === null) throw new Error("Błędne hasło RCON");
    this.connected = true;
  }

  _sendPacket(type, payload, isAuth = false) {
    return new Promise((resolve, reject) => {
      this.requestId++;
      const id = this.requestId;
      const payloadBuf = Buffer.from(payload, "utf8");
      const body = Buffer.alloc(10 + payloadBuf.length);
      let off = 0;
      body.writeInt32LE(id, off);
      off += 4;
      body.writeInt32LE(type, off);
      off += 4;
      payloadBuf.copy(body, off);
      off += payloadBuf.length;
      body.writeInt8(0, off);
      off += 1;
      body.writeInt8(0, off);
      off += 1;

      const packet = Buffer.alloc(4 + body.length);
      packet.writeInt32LE(body.length, 0);
      body.copy(packet, 4);

      if (isAuth) {
        this.authResolver = { resolve, reject, sentId: id };
      } else {
        this.pending.set(id, { resolve, reject });
      }
      this.socket.write(packet);
    });
  }

  _handleData(data) {
    this.buffer = this.buffer ? Buffer.concat([this.buffer, data]) : data;
    while (this.buffer.length >= 4) {
      const length = this.buffer.readInt32LE(0);
      if (this.buffer.length < 4 + length) return;
      const packet = this.buffer.slice(4, 4 + length);
      this.buffer = this.buffer.slice(4 + length);
      if (packet.length < 8) continue;

      const id = packet.readInt32LE(0);
      const text = packet.slice(8, packet.length - 2).toString("utf8");

      if (this.authResolver && (id === this.authResolver.sentId || id === -1)) {
        const ar = this.authResolver;
        this.authResolver = null;
        ar.resolve(id === -1 ? null : text);
        continue;
      }

      const p = this.pending.get(id);
      if (p) {
        this.pending.delete(id);
        p.resolve(text);
      }
    }
  }

  command(cmd) {
    return this._sendPacket(2, cmd);
  }

  close() {
    try {
      this.socket?.destroy();
    } catch {}
  }
}

async function api(method, pathQs, payload) {
  const url = QUEUE_URL + pathQs;
  const res = await fetch(url, {
    method,
    headers: {
      "x-mc-token": TOKEN,
      ...(payload ? { "Content-Type": "application/json" } : {}),
    },
    body: payload ? JSON.stringify(payload) : undefined,
  });
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`HTTP ${res.status}: ${text.slice(0, 200)}`);
  }
  return res.json();
}

async function tick() {
  const data = await api("GET", `?limit=${BATCH}`);
  const commands = data.commands || [];
  if (!commands.length) return 0;

  let rcon;
  const results = [];
  try {
    rcon = new Rcon(RCON_HOST, RCON_PORT, RCON_PASSWORD);
    await rcon.connect();
    for (const c of commands) {
      try {
        const out = await rcon.command(c.command);
        console.log(`[OK] ${c.command} -> ${(out || "").trim().slice(0, 120)}`);
        results.push({ id: c.id, ok: true });
      } catch (exc) {
        console.log(`[ERR] ${c.command}: ${exc.message}`);
        results.push({ id: c.id, ok: false, error: exc.message });
      }
    }
  } catch (exc) {
    console.log(`[RCON] ${exc.message}`);
    for (const c of commands) results.push({ id: c.id, ok: false, error: exc.message });
  } finally {
    if (rcon) rcon.close();
  }

  await api("POST", "", { results });
  return results.length;
}

async function main() {
  if (!TOKEN) throw new Error("Brak MC_DELIVERY_TOKEN");
  if (!RCON_PASSWORD) throw new Error("Brak RCON_PASSWORD");
  console.log(`Agent dostaw BadBoysMC -> ${QUEUE_URL} (co ${POLL_SECONDS}s)`);
  while (true) {
    try {
      const n = await tick();
      if (n) console.log(`Przetworzono ${n} komend`);
    } catch (exc) {
      console.log(`[BŁĄD] ${exc.message}`);
    }
    await new Promise((r) => setTimeout(r, POLL_SECONDS * 1000));
  }
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
