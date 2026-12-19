'use strict';

const http = require('http');
const net = require('net');
const dgram = require('dgram');
const { WebSocketServer } = require('ws');

const UUID = (process.env.UUID || '').trim().toLowerCase();
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

function uuidToBuffer(uuid) {
  return Buffer.from(uuid.replace(/-/g, ''), 'hex');
}
const UUID_BUF = UUID_RE.test(UUID) ? uuidToBuffer(UUID) : null;
if (!UUID_BUF) {
  console.error('WARNING: UUID env var is missing or invalid; /ws and /sub are disabled until it is set.');
}

function nodeList(req) {
  const nodes = [];
  if (process.env.US_HOST) nodes.push({ host: process.env.US_HOST.trim(), remark: process.env.US_REMARK || '美国机房' });
  if (process.env.SG_HOST) nodes.push({ host: process.env.SG_HOST.trim(), remark: process.env.SG_REMARK || '新加坡机房' });
  if (nodes.length) return nodes;
  const host = (req.headers.host || '').split(':')[0];
  return host ? [{ host, remark: '节点' }] : [];
}

function vlessLink({ host, remark }) {
  const params = new URLSearchParams({
    encryption: 'none',
    security: 'tls',
    type: 'ws',
    host,
    sni: host,
    path: '/ws',
  });
  return `vless://${UUID}@${host}:443?${params.toString()}#${encodeURIComponent(remark)}`;
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('ok');
    return;
  }
  if (url.pathname === '/sub') {
    if (!UUID_BUF) {
      res.writeHead(503, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('UUID not configured');
      return;
    }
    const links = nodeList(req).map(vlessLink).join('\n');
    res.writeHead(200, {
      'Content-Type': 'text/plain; charset=utf-8',
      'Cache-Control': 'no-store',
    });
    res.end(Buffer.from(links, 'utf8').toString('base64'));
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('not found');
});

// ---- VLESS over WebSocket ----

function isPrivateIP(ip) {
  if (net.isIPv4(ip)) {
    const [a, b] = ip.split('.').map(Number);
    return (
      a === 0 || a === 10 || a === 127 ||
      (a === 169 && b === 254) ||
      (a === 172 && b >= 16 && b <= 31) ||
      (a === 192 && b === 168) ||
      (a === 100 && b >= 64 && b <= 127) ||
      a >= 224
    );
  }
  if (net.isIPv6(ip)) {
    const s = ip.toLowerCase();
    return s === '::1' || s === '::' || s.startsWith('fe8') || s.startsWith('fe9') ||
      s.startsWith('fea') || s.startsWith('feb') || s.startsWith('fc') || s.startsWith('fd') ||
      s.startsWith('::ffff:127.') || s.startsWith('::ffff:10.') || s.startsWith('::ffff:192.168.');
  }
  return false;
}

// Returns null when more bytes are needed; throws on an invalid header.
function parseVlessHeader(buf) {
  if (buf.length < 1 + 16 + 1) return null;
  const version = buf[0];
  if (!UUID_BUF || !buf.subarray(1, 17).equals(UUID_BUF)) throw new Error('bad uuid');
  const addonsLen = buf[17];
  let off = 18 + addonsLen;
  if (buf.length < off + 1 + 2 + 1) return null;
  const command = buf[off]; off += 1;
  const port = buf.readUInt16BE(off); off += 2;
  const addrType = buf[off]; off += 1;
  let host;
  if (addrType === 1) {
    if (buf.length < off + 4) return null;
    host = [...buf.subarray(off, off + 4)].join('.'); off += 4;
  } else if (addrType === 2) {
    if (buf.length < off + 1) return null;
    const len = buf[off]; off += 1;
    if (buf.length < off + len) return null;
    host = buf.subarray(off, off + len).toString('utf8'); off += len;
  } else if (addrType === 3) {
    if (buf.length < off + 16) return null;
    const parts = [];
    for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(off + i).toString(16));
    host = parts.join(':'); off += 16;
  } else {
    throw new Error('bad address type');
  }
  if (command !== 1 && command !== 2) throw new Error('unsupported command');
  if (!host || port === 0) throw new Error('bad destination');
  if (isPrivateIP(host) || host.toLowerCase() === 'localhost' || host.toLowerCase().endsWith('.local')) {
    throw new Error('private destination blocked');
  }
  return { version, command, host, port, headerLen: off };
}

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname !== '/ws' || !UUID_BUF) {
    socket.write('HTTP/1.1 404 Not Found\r\n\r\n');
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => handleConnection(ws));
});

function handleConnection(ws) {
  let buffer = Buffer.alloc(0);
  let header = null;
  let tcp = null;
  let udp = null;
  let udpBuf = Buffer.alloc(0);
  let responseHeaderSent = false;
  let closed = false;

  const sendResponseHeader = () => {
    if (!responseHeaderSent && ws.readyState === ws.OPEN) {
      ws.send(Buffer.from([header.version, 0]));
      responseHeaderSent = true;
    }
  };
  const cleanup = () => {
    if (closed) return;
    closed = true;
    if (tcp) tcp.destroy();
    if (udp) { try { udp.close(); } catch { /* already closed */ } }
    try { ws.close(); } catch { /* already closed */ }
  };

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!header) {
      buffer = Buffer.concat([buffer, chunk]);
      let parsed;
      try {
        parsed = parseVlessHeader(buffer);
      } catch {
        cleanup();
        return;
      }
      if (!parsed) return; // wait for the rest of the header
      header = parsed;
      const payload = buffer.subarray(header.headerLen);
      buffer = Buffer.alloc(0);

      if (header.command === 1) {
        tcp = net.connect({ host: header.host, port: header.port }, () => {
          sendResponseHeader();
          if (payload.length) tcp.write(payload);
        });
        tcp.setTimeout(0);
        tcp.on('data', (d) => { if (ws.readyState === ws.OPEN) ws.send(d); });
        tcp.on('error', cleanup);
        tcp.on('close', cleanup);
      } else {
        udp = dgram.createSocket(net.isIPv6(header.host) ? 'udp6' : 'udp4');
        udp.on('message', (msg) => {
          sendResponseHeader();
          const framed = Buffer.concat([Buffer.from([(msg.length >> 8) & 0xff, msg.length & 0xff]), msg]);
          if (ws.readyState === ws.OPEN) ws.send(framed);
        });
        udp.on('error', cleanup);
        if (payload.length) forwardUdp(payload);
      }
      return;
    }
    if (tcp) {
      if (!tcp.destroyed) tcp.write(chunk);
    } else if (udp) {
      forwardUdp(chunk);
    }
  });

  function forwardUdp(chunk) {
    udpBuf = Buffer.concat([udpBuf, chunk]);
    while (udpBuf.length >= 2) {
      const len = udpBuf.readUInt16BE(0);
      if (udpBuf.length < 2 + len) break;
      const packet = udpBuf.subarray(2, 2 + len);
      udpBuf = udpBuf.subarray(2 + len);
      udp.send(packet, header.port, header.host, () => {});
    }
  }

  ws.on('close', cleanup);
  ws.on('error', cleanup);
}

// Keepalive so idle tunnels survive intermediary timeouts.
const pingTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.readyState === ws.OPEN) ws.ping();
  }
}, 30000);
pingTimer.unref();

// Railway injects PORT; the public domain targets 8080. Listen on both when they differ.
const ports = [...new Set([8080, Number(process.env.PORT) || 8080])];
let listening = 0;
for (const port of ports) {
  const s = port === ports[0] ? server : http.createServer(server.listeners('request')[0]);
  if (s !== server) s.on('upgrade', server.listeners('upgrade')[0]);
  s.listen(port, '0.0.0.0', () => {
    console.log(`listening on ${port}`);
    if (++listening === ports.length) console.log('ready');
  });
}

process.on('SIGTERM', () => process.exit(0));
