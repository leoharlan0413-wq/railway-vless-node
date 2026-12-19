// Cloudflare Worker: / returns ok, /ws speaks VLESS over WebSocket,
// /sub returns a base64 subscription with one node for this Worker's host.
// Set the UUID secret/var on the Worker; never commit a real UUID.
import { connect } from 'cloudflare:sockets';

const REMARK = 'Cloudflare全球节点';

function uuidToBytes(uuid) {
  const hex = uuid.replace(/-/g, '');
  const bytes = new Uint8Array(16);
  for (let i = 0; i < 16; i++) bytes[i] = parseInt(hex.substr(i * 2, 2), 16);
  return bytes;
}

function base64Utf8(str) {
  const bytes = new TextEncoder().encode(str);
  let bin = '';
  for (const b of bytes) bin += String.fromCharCode(b);
  return btoa(bin);
}

function isPrivateIP(ip) {
  const m = ip.match(/^(\d+)\.(\d+)\.(\d+)\.(\d+)$/);
  if (m) {
    const [a, b] = [Number(m[1]), Number(m[2])];
    return a === 0 || a === 10 || a === 127 || (a === 169 && b === 254) ||
      (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) ||
      (a === 100 && b >= 64 && b <= 127) || a >= 224;
  }
  const s = ip.toLowerCase();
  return s === '::1' || s === '::' || s.startsWith('fe8') || s.startsWith('fe9') ||
    s.startsWith('fea') || s.startsWith('feb') || s.startsWith('fc') || s.startsWith('fd');
}

// Returns null when more bytes are needed; throws on an invalid header.
function parseVlessHeader(buf, uuidBytes) {
  if (buf.length < 18) return null;
  const version = buf[0];
  for (let i = 0; i < 16; i++) {
    if (buf[1 + i] !== uuidBytes[i]) throw new Error('bad uuid');
  }
  let off = 18 + buf[17]; // skip addons
  if (buf.length < off + 4) return null;
  const command = buf[off]; off += 1;
  const port = (buf[off] << 8) | buf[off + 1]; off += 2;
  const addrType = buf[off]; off += 1;
  let host;
  if (addrType === 1) {
    if (buf.length < off + 4) return null;
    host = [...buf.subarray(off, off + 4)].join('.'); off += 4;
  } else if (addrType === 2) {
    if (buf.length < off + 1) return null;
    const len = buf[off]; off += 1;
    if (buf.length < off + len) return null;
    host = new TextDecoder().decode(buf.subarray(off, off + len)); off += len;
  } else if (addrType === 3) {
    if (buf.length < off + 16) return null;
    const parts = [];
    for (let i = 0; i < 16; i += 2) {
      parts.push(((buf[off + i] << 8) | buf[off + i + 1]).toString(16));
    }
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

function concat(a, b) {
  const out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return out;
}

async function handleWs(ws, request, env) {
  const uuidBytes = uuidToBytes(env.UUID);
  let buffer = new Uint8Array(0);
  let header = null;
  let tcpWriter = null;
  let udpBuffer = new Uint8Array(0);
  let responseHeaderSent = false;

  const sendResponseHeader = () => {
    if (!responseHeaderSent) {
      ws.send(new Uint8Array([header.version, 0]));
      responseHeaderSent = true;
    }
  };
  const close = () => { try { ws.close(); } catch { /* already closed */ } };

  async function forwardDns(chunk) {
    udpBuffer = concat(udpBuffer, chunk);
    while (udpBuffer.length >= 2) {
      const len = (udpBuffer[0] << 8) | udpBuffer[1];
      if (udpBuffer.length < 2 + len) break;
      const packet = udpBuffer.subarray(2, 2 + len);
      udpBuffer = udpBuffer.subarray(2 + len);
      try {
        const resp = await fetch('https://cloudflare-dns.com/dns-query', {
          method: 'POST',
          headers: { 'Content-Type': 'application/dns-message' },
          body: packet,
        });
        const answer = new Uint8Array(await resp.arrayBuffer());
        sendResponseHeader();
        const framed = new Uint8Array(2 + answer.length);
        framed[0] = (answer.length >> 8) & 0xff;
        framed[1] = answer.length & 0xff;
        framed.set(answer, 2);
        ws.send(framed);
      } catch {
        close();
        return;
      }
    }
  }

  async function onChunk(chunk) {
    if (!header) {
      buffer = concat(buffer, chunk);
      let parsed;
      try {
        parsed = parseVlessHeader(buffer, uuidBytes);
      } catch {
        close();
        return;
      }
      if (!parsed) return;
      header = parsed;
      const payload = buffer.subarray(header.headerLen);
      buffer = new Uint8Array(0);

      if (header.command === 2) {
        // UDP: only DNS (port 53) is supported, via DNS-over-HTTPS.
        if (header.port !== 53) { close(); return; }
        if (payload.length) await forwardDns(payload);
        return;
      }

      let socket;
      try {
        socket = connect({ hostname: header.host, port: header.port });
      } catch {
        close();
        return;
      }
      tcpWriter = socket.writable.getWriter();
      sendResponseHeader();
      if (payload.length) await tcpWriter.write(payload);
      // Pump remote -> client.
      (async () => {
        const reader = socket.readable.getReader();
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            if (value && value.length) ws.send(value);
          }
        } catch { /* remote closed */ }
        close();
      })();
      ws.addEventListener('close', () => {
        try { socket.close(); } catch { /* already closed */ }
      });
      return;
    }
    if (tcpWriter) {
      try { await tcpWriter.write(chunk); } catch { close(); }
    } else if (header.command === 2) {
      await forwardDns(chunk);
    }
  }

  ws.addEventListener('message', (event) => {
    const data = event.data;
    const chunk = typeof data === 'string'
      ? new TextEncoder().encode(data)
      : new Uint8Array(data);
    onChunk(chunk).catch(close);
  });
  ws.addEventListener('error', close);

  // WebSocket early data (path /ws?ed=2048), when the client uses it.
  const early = request.headers.get('sec-websocket-protocol');
  if (early) {
    try {
      const bin = atob(early.replace(/-/g, '+').replace(/_/g, '/'));
      const bytes = new Uint8Array(bin.length);
      for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
      await onChunk(bytes);
    } catch { /* not early data */ }
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/') {
      return new Response('ok', { headers: { 'Content-Type': 'text/plain; charset=utf-8' } });
    }
    if (url.pathname === '/sub') {
      if (!env.UUID) return new Response('UUID not configured', { status: 503 });
      const host = url.hostname;
      const params = new URLSearchParams({
        encryption: 'none',
        security: 'tls',
        type: 'ws',
        host,
        sni: host,
        path: '/ws',
      });
      const link = `vless://${env.UUID}@${host}:443?${params.toString()}#${encodeURIComponent(REMARK)}`;
      return new Response(base64Utf8(link), {
        headers: { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store' },
      });
    }
    if (url.pathname === '/ws') {
      if (!env.UUID) return new Response('UUID not configured', { status: 503 });
      if (request.headers.get('Upgrade') !== 'websocket') {
        return new Response('expected websocket', { status: 426 });
      }
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      server.accept();
      handleWs(server, request, env).catch(() => { try { server.close(); } catch { /* noop */ } });
      return new Response(null, { status: 101, webSocket: client });
    }
    return new Response('not found', { status: 404 });
  },
};
