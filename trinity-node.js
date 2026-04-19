/**
 * trinity-node.js
 * ───────────────────────────────────────────────────────
 * Drop this file on every machine. Run it with:
 *
 *   node trinity-node.js
 *
 * Each machine becomes:
 *   • A signal server (WebSocket, port 8080)
 *   • A static file server (HTTP, port 8080)
 *   • A peer bootstrapper (dials known peers + mDNS LAN discovery)
 *
 * Config — edit PEERS and PORT below, or use env vars:
 *   TRINITY_PEERS=ws://192.168.1.10:8080,ws://192.168.1.11:8080
 *   PORT=8080
 * ───────────────────────────────────────────────────────
 */

import { createServer } from "http"
import { readFileSync, existsSync } from "fs"
import { randomUUID } from "node:crypto"
import { WebSocketServer, WebSocket } from "ws"
import { networkInterfaces } from "os"
import path from "path"
import { fileURLToPath } from "url"

const __dirname = path.dirname(fileURLToPath(import.meta.url))

// ─── CONFIG ──────────────────────────────────────────────────────────────────

const PORT = Number(process.env.PORT || 8080)

// List of OTHER machines' signal servers to bootstrap from.
// Each entry is a ws:// URL to another machine running this same script.
const KNOWN_PEERS = (process.env.TRINITY_PEERS || "")
  .split(",")
  .map(s => s.trim())
  .filter(Boolean)

// How often to re-announce ourselves to known peers (ms)
const PEER_ANNOUNCE_INTERVAL = 15_000

// mDNS service name for LAN auto-discovery
const MDNS_SERVICE = "_trinity._tcp"

// ─── SIGNAL SERVER STATE ─────────────────────────────────────────────────────

const rooms = new Map()            // roomId → Map<peerId, { ws, identity, nodeUrl }>
const federatedPeers = new Map()   // url → { ws, status }
const peerNodeIndex = new Map()    // peerId → nodeUrl  (for cross-node signal routing)

// ─── HTTP + WEBSOCKET SERVER ─────────────────────────────────────────────────

const httpServer = createServer((req, res) => {
  // Health check
  if (req.url === "/health") {
    return respondJson(res, 200, {
      ok: true,
      node: getSelfInfo(),
      rooms: Array.from(rooms.keys()),
      federatedPeers: Array.from(federatedPeers.keys()),
    })
  }

  // ICE server list
  if (req.url === "/ice") {
    return respondJson(res, 200, {
      iceServers: [
        { urls: ["stun:stun.l.google.com:19302", "stun:stun1.l.google.com:19302"] }
      ]
    })
  }

  // Peer list endpoint — other nodes call this to discover us
  if (req.url === "/peers") {
    return respondJson(res, 200, {
      self: `ws://${getLocalIP()}:${PORT}`,
      knownPeers: Array.from(federatedPeers.keys()),
    })
  }

  // Serve the HTML chat file
  const htmlPath = path.join(__dirname, "trinity-chat.html")
  if (existsSync(htmlPath)) {
    res.writeHead(200, { "Content-Type": "text/html" })
    res.end(readFileSync(htmlPath))
    return
  }

  res.writeHead(404)
  res.end("trinity-chat.html not found in the same directory as trinity-node.js")
})

const wss = new WebSocketServer({ server: httpServer })

// ─── WEBSOCKET — BROWSER CLIENTS (signal protocol) ──────────────────────────

wss.on("connection", (ws, req) => {
  // Federated peer nodes identify themselves with ?federation=1
  const url = new URL(req.url || "/", `http://localhost`)
  if (url.searchParams.get("federation") === "1") {
    handleFederationConnection(ws, req)
    return
  }

  // Normal browser client
  handleBrowserConnection(ws)
})

function handleBrowserConnection(ws) {
  let roomId = null
  let peerIdentity = null
  const peerId = randomUUID()

  send(ws, {
    type: "init",
    peerId,
    iceDiscoveryUrl: `http://${getLocalIP()}:${PORT}/ice`,
  })

  ws.on("message", (raw) => {
    const data = safeJsonParse(raw)
    if (!data) return

    if (data.type === "join") {
      roomId = sanitize(data.room)
      if (!roomId) return
      peerIdentity = sanitizeIdentity(data.identity)

      if (!rooms.has(roomId)) rooms.set(roomId, new Map())
      const room = rooms.get(roomId)

      // Send ALL known peers (local + remote stubs) to the joining peer
      send(ws, { type: "peers", peers: Array.from(room.keys()) })

      // Announce to existing local peers only
      room.forEach((peer) => {
        if (peer.ws) send(peer.ws, { type: "peer-join", peerId })
      })

      // Register locally (ws = local socket, nodeUrl = null means local)
      room.set(peerId, { ws, identity: peerIdentity, nodeUrl: null })
      peerNodeIndex.set(peerId, null)

      // Tell federated nodes: new peer joined this room on our node
      federateSend({ type: "_fed_peer_join", roomId, peerId, identity: peerIdentity, fromNode: `ws://${getLocalIP()}:${PORT}` })
      return
    }

    if (!roomId) return

    if (data.type === "signal") {
      const room = rooms.get(roomId)
      if (!room) return
      const target = room.get(data.to)
      if (target) {
        if (target.ws) {
          // Local peer — deliver directly
          send(target.ws, { type: "signal", from: peerId, identity: peerIdentity, signal: data.signal })
        } else {
          // Remote peer — route to its home node via federation
          const targetNode = peerNodeIndex.get(data.to)
          federateSendTo(targetNode, { type: "_fed_signal", roomId, from: peerId, to: data.to, identity: peerIdentity, signal: data.signal })
        }
      }
      return
    }

    // Relay event to all local room members + federated peers
    const room = rooms.get(roomId)
    if (!room) return
    room.forEach((peer, id) => {
      if (id !== peerId && peer.ws && peer.ws.readyState === 1) peer.ws.send(raw)
    })
    federateBroadcast(raw, roomId)
  })

  ws.on("close", () => {
    if (!roomId) return
    const room = rooms.get(roomId)
    if (!room) return
    room.delete(peerId)
    peerNodeIndex.delete(peerId)
    room.forEach((peer) => {
      if (peer.ws) send(peer.ws, { type: "peer-leave", peerId })
    })
    if (room.size === 0) rooms.delete(roomId)
    // Tell other nodes this peer left
    federateSend({ type: "_fed_peer_leave", roomId, peerId })
  })
}

// ─── FEDERATION — peer node connections ─────────────────────────────────────

function handleFederationMessage(data, replyWs) {
  if (data.type === "_fed_announce") {
    const peerUrl = data.selfUrl
    if (peerUrl && !federatedPeers.has(peerUrl)) {
      console.log(`[federation] discovered peer ${peerUrl}`)
      federatedPeers.set(peerUrl, { ws: null, status: "discovered" })
      dialPeer(peerUrl)
      if (replyWs && replyWs.readyState === 1)
        replyWs.send(JSON.stringify({ type: "_fed_peers", peers: Array.from(federatedPeers.keys()) }))
    }
    // Share current room membership so the new node can populate its stubs
    const snapshot = {}
    rooms.forEach((room, roomId) => {
      snapshot[roomId] = Array.from(room.entries())
        .filter(([, p]) => p.nodeUrl === null)
        .map(([peerId, p]) => ({ peerId, identity: p.identity }))
    })
    if (replyWs && replyWs.readyState === 1)
      replyWs.send(JSON.stringify({ type: "_fed_room_snapshot", snapshot, fromNode: `ws://${getLocalIP()}:${PORT}` }))
    return
  }

  if (data.type === "_fed_room_snapshot") {
    const fromNode = data.fromNode
    const snapshot = data.snapshot || {}
    Object.entries(snapshot).forEach(([roomId, peers]) => {
      if (!rooms.has(roomId)) rooms.set(roomId, new Map())
      const room = rooms.get(roomId)
      peers.forEach(({ peerId, identity }) => {
        if (!room.has(peerId)) {
          room.set(peerId, { ws: null, identity, nodeUrl: fromNode })
          peerNodeIndex.set(peerId, fromNode)
        }
      })
    })
    return
  }

  if (data.type === "_fed_peer_join") {
    const { roomId, peerId, identity, fromNode } = data
    if (!rooms.has(roomId)) rooms.set(roomId, new Map())
    const room = rooms.get(roomId)
    if (!room.has(peerId)) {
      room.set(peerId, { ws: null, identity, nodeUrl: fromNode })
      peerNodeIndex.set(peerId, fromNode)
      room.forEach((peer) => {
        if (peer.ws && peer.ws.readyState === 1) send(peer.ws, { type: "peer-join", peerId })
      })
    }
    return
  }

  if (data.type === "_fed_peer_leave") {
    const { roomId, peerId } = data
    const room = rooms.get(roomId)
    if (!room) return
    room.delete(peerId)
    peerNodeIndex.delete(peerId)
    room.forEach((peer) => {
      if (peer.ws && peer.ws.readyState === 1) send(peer.ws, { type: "peer-leave", peerId })
    })
    if (room.size === 0) rooms.delete(roomId)
    return
  }

  if (data.type === "_fed_signal") {
    const { roomId, from, to, identity, signal } = data
    const room = rooms.get(roomId)
    if (!room) return
    const target = room.get(to)
    if (target?.ws && target.ws.readyState === 1) {
      send(target.ws, { type: "signal", from, identity, signal })
    }
    return
  }

  if (data.type === "_fed_event" && data.roomId) {
    const room = rooms.get(data.roomId)
    if (!room) return
    const payload = JSON.stringify(data.event)
    room.forEach(peer => {
      if (peer.ws && peer.ws.readyState === 1) peer.ws.send(payload)
    })
  }
}

function handleFederationConnection(ws, req) {
  console.log(`[federation] inbound connection from ${req.socket.remoteAddress}`)
  ws.on("message", (raw) => {
    const data = safeJsonParse(raw)
    if (!data) return
    handleFederationMessage(data, ws)
  })
}

// Send a federation message to all connected peer nodes
function federateSend(msg) {
  const payload = JSON.stringify(msg)
  federatedPeers.forEach(({ ws }) => {
    if (ws && ws.readyState === 1) ws.send(payload)
  })
}

// Send a federation message to one specific node
function federateSendTo(nodeUrl, msg) {
  if (!nodeUrl) return
  const peer = federatedPeers.get(nodeUrl)
  if (peer?.ws && peer.ws.readyState === 1) peer.ws.send(JSON.stringify(msg))
}

function federateBroadcast(raw, roomId) {
  const event = safeJsonParse(raw)
  if (!event) return
  const payload = JSON.stringify({ type: "_fed_event", roomId, event })
  federatedPeers.forEach(({ ws }) => {
    if (ws && ws.readyState === 1) ws.send(payload)
  })
}

// ─── PEER DIALING (outbound federation) ─────────────────────────────────────

function dialPeer(peerUrl) {
  if (federatedPeers.get(peerUrl)?.ws?.readyState === 1) return

  const wsUrl = peerUrl.replace(/\/$/, "") + "?federation=1"
  let ws

  try {
    ws = new WebSocket(wsUrl)
  } catch (e) {
    console.warn(`[federation] could not dial ${peerUrl}: ${e.message}`)
    return
  }

  federatedPeers.set(peerUrl, { ws, status: "connecting" })

  ws.on("open", () => {
    console.log(`[federation] connected to ${peerUrl}`)
    federatedPeers.set(peerUrl, { ws, status: "connected" })

    // Announce ourselves
    ws.send(JSON.stringify({
      type: "_fed_announce",
      selfUrl: `ws://${getLocalIP()}:${PORT}`,
    }))
  })

  ws.on("message", (raw) => {
    const data = safeJsonParse(raw)
    if (!data) return

    if (data.type === "_fed_peers") {
      ;(data.peers || []).forEach(url => {
        if (url !== `ws://${getLocalIP()}:${PORT}` && !federatedPeers.has(url)) {
          console.log(`[federation] learned about new peer ${url}`)
          federatedPeers.set(url, { ws: null, status: "discovered" })
          dialPeer(url)
        }
      })
      return
    }
    handleFederationMessage(data, ws)
  })

  ws.on("close", () => {
    console.log(`[federation] disconnected from ${peerUrl}, retrying in 10s`)
    federatedPeers.set(peerUrl, { ws: null, status: "disconnected" })
    setTimeout(() => dialPeer(peerUrl), 10_000)
  })

  ws.on("error", () => {
    // handled by close
  })
}

// ─── mDNS LAN DISCOVERY ──────────────────────────────────────────────────────

async function startMDNS() {
  try {
    // Dynamically import mdns — optional dependency
    const { createAdvertisement, createBrowser, tcp } = await import("mdns")

    // Advertise ourselves
    const ad = createAdvertisement(tcp("trinity"), PORT, {
      name: `trinity-${getLocalIP().replace(/\./g, "-")}`,
      txtRecord: { ver: "1" },
    })
    ad.start()
    console.log(`[mDNS] advertising ${MDNS_SERVICE} on port ${PORT}`)

    // Browse for other trinity nodes
    const browser = createBrowser(tcp("trinity"))
    browser.on("serviceUp", (service) => {
      const ip = service.addresses?.[0]
      const port = service.port
      if (!ip || !port) return
      const url = `ws://${ip}:${port}`
      if (url === `ws://${getLocalIP()}:${PORT}`) return // self
      if (!federatedPeers.has(url)) {
        console.log(`[mDNS] discovered ${url}`)
        federatedPeers.set(url, { ws: null, status: "discovered" })
        dialPeer(url)
      }
    })
    browser.start()
  } catch (e) {
    // mdns not installed — fall back to a simple UDP broadcast discovery
    console.log("[mDNS] mdns package not found, using UDP broadcast discovery fallback")
    startUDPDiscovery()
  }
}

// ─── UDP BROADCAST FALLBACK (no mdns package needed) ────────────────────────

function startUDPDiscovery() {
  import("dgram").then(({ createSocket }) => {
    const DISCOVERY_PORT = 45678
    const DISCOVERY_MSG = Buffer.from(
      JSON.stringify({ type: "trinity-hello", port: PORT, ip: getLocalIP() })
    )

    const sock = createSocket({ type: "udp4", reuseAddr: true })

    sock.bind(DISCOVERY_PORT, () => {
      sock.setBroadcast(true)
      sock.addMembership("224.0.0.251") // mDNS multicast group
    })

    sock.on("message", (msg, rinfo) => {
      try {
        const data = JSON.parse(msg.toString())
        if (data.type !== "trinity-hello") return
        const url = `ws://${data.ip || rinfo.address}:${data.port}`
        if (url === `ws://${getLocalIP()}:${PORT}`) return
        if (!federatedPeers.has(url)) {
          console.log(`[UDP discovery] found ${url}`)
          federatedPeers.set(url, { ws: null, status: "discovered" })
          dialPeer(url)
        }
      } catch {}
    })

    // Announce ourselves periodically
    function announce() {
      sock.send(DISCOVERY_MSG, 0, DISCOVERY_MSG.length, DISCOVERY_PORT, "224.0.0.251")
    }

    announce()
    setInterval(announce, PEER_ANNOUNCE_INTERVAL)
    console.log(`[UDP discovery] broadcasting on 224.0.0.251:${DISCOVERY_PORT}`)
  }).catch(() => {
    console.log("[discovery] UDP fallback unavailable")
  })
}

// ─── HELPERS ─────────────────────────────────────────────────────────────────

function getLocalIP() {
  const nets = networkInterfaces()
  for (const name of Object.keys(nets)) {
    for (const net of nets[name]) {
      if (net.family === "IPv4" && !net.internal) return net.address
    }
  }
  return "127.0.0.1"
}

function getSelfInfo() {
  return {
    ip: getLocalIP(),
    port: PORT,
    signalUrl: `ws://${getLocalIP()}:${PORT}`,
    chatUrl: `http://${getLocalIP()}:${PORT}`,
  }
}

function send(ws, data) {
  if (ws.readyState === 1) ws.send(JSON.stringify(data))
}

function respondJson(res, status, payload) {
  res.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store" })
  res.end(JSON.stringify(payload))
}

function sanitize(value) {
  if (typeof value !== "string") return null
  const v = value.trim()
  return v && v.length <= 128 ? v : null
}

function sanitizeIdentity(identity) {
  if (!identity || typeof identity !== "object") return null
  return {
    id: typeof identity.id === "string" ? identity.id.slice(0, 128) : null,
    name: typeof identity.name === "string" ? identity.name.slice(0, 128) : null,
  }
}

function safeJsonParse(raw) {
  try { return JSON.parse(typeof raw === "string" ? raw : raw.toString("utf8")) }
  catch { return null }
}

// ─── BOOT ─────────────────────────────────────────────────────────────────────

httpServer.listen(PORT, "0.0.0.0", () => {
  const info = getSelfInfo()
  console.log("")
  console.log("┌─────────────────────────────────────────┐")
  console.log("│  Trinity Node — decentralized mesh      │")
  console.log("├─────────────────────────────────────────┤")
  console.log(`│  Chat UI  : ${info.chatUrl.padEnd(29)}│`)
  console.log(`│  Signal   : ${info.signalUrl.padEnd(29)}│`)
  console.log(`│  Health   : ${(info.chatUrl + "/health").padEnd(29)}│`)
  console.log("└─────────────────────────────────────────┘")
  console.log("")

  // Dial known peers from config/env
  if (KNOWN_PEERS.length > 0) {
    console.log(`[federation] dialing ${KNOWN_PEERS.length} known peer(s)...`)
    KNOWN_PEERS.forEach(url => {
      federatedPeers.set(url, { ws: null, status: "pending" })
      dialPeer(url)
    })
  } else {
    console.log("[federation] no TRINITY_PEERS set — relying on LAN discovery")
  }

  // Start mDNS / UDP LAN discovery
  startMDNS()

  // Periodic re-announce to known peers
  setInterval(() => {
    KNOWN_PEERS.forEach(url => dialPeer(url))
  }, PEER_ANNOUNCE_INTERVAL)
})
