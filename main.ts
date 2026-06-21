// VLESS over WebSocket for Deno Deploy
// 新加坡节点 - 自动路由到最近机房

const UUID = Deno.env.get("UUID") || "e0240134-0986-4b92-a230-fdc8d1200456";

function parseUUID(uuid: string): Uint8Array {
  const hex = uuid.replace(/-/g, "");
  const bytes = new Uint8Array(16);
  for (let i = 0; i < 16; i++) {
    bytes[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return bytes;
}

const uuidBytes = parseUUID(UUID);

function checkUUID(data: Uint8Array): boolean {
  for (let i = 0; i < 16; i++) {
    if (data[i] !== uuidBytes[i]) return false;
  }
  return true;
}

async function handleVless(ws: WebSocket) {
  let targetConn: Deno.TcpConn | null = null;
  let headerDone = false;
  let buffer = new Uint8Array(0);

  ws.onmessage = async (event) => {
    const data = event.data instanceof ArrayBuffer
      ? new Uint8Array(event.data)
      : new Uint8Array(await (event.data as Blob).arrayBuffer());

    if (!headerDone) {
      // 拼接buffer直到头部解析完成
      const tmp = new Uint8Array(buffer.length + data.length);
      tmp.set(buffer);
      tmp.set(data, buffer.length);
      buffer = tmp;

      if (buffer.length < 24) return;

      // VLESS 协议头: version(1) + uuid(16) + addon_len(1) + cmd(1) + port(2) + addr_type(1) + addr
      // version
      // const version = buffer[0]; // unused
      // uuid check
      if (!checkUUID(buffer.slice(1, 17))) {
        ws.close(1008, "Invalid UUID");
        return;
      }

      const addonLen = buffer[17];
      const offset = 18 + addonLen;
      if (buffer.length < offset + 4) return;

      const cmd = buffer[offset];
      if (cmd !== 1) { // 只支持 TCP
        ws.close(1008, "Only TCP supported");
        return;
      }

      const port = (buffer[offset + 1] << 8) | buffer[offset + 2];
      const addrType = buffer[offset + 3];
      let addr = "";
      let addrEnd = offset + 4;

      if (addrType === 1) {
        // IPv4
        if (buffer.length < addrEnd + 4) return;
        addr = Array.from(buffer.slice(addrEnd, addrEnd + 4)).join(".");
        addrEnd += 4;
      } else if (addrType === 2) {
        // Domain
        if (buffer.length < addrEnd + 1) return;
        const domainLen = buffer[addrEnd];
        addrEnd += 1;
        if (buffer.length < addrEnd + domainLen) return;
        addr = new TextDecoder().decode(buffer.slice(addrEnd, addrEnd + domainLen));
        addrEnd += domainLen;
      } else if (addrType === 3) {
        // IPv6
        if (buffer.length < addrEnd + 16) return;
        const ipv6Parts = [];
        for (let i = 0; i < 8; i++) {
          ipv6Parts.push(
            ((buffer[addrEnd + i * 2] << 8) | buffer[addrEnd + i * 2 + 1])
              .toString(16)
          );
        }
        addr = ipv6Parts.join(":");
        addrEnd += 16;
      } else {
        ws.close(1008, "Unknown addr type");
        return;
      }

      headerDone = true;
      const remaining = buffer.slice(addrEnd);
      buffer = new Uint8Array(0);

      try {
        targetConn = await Deno.connect({ hostname: addr, port });
        // 发送 VLESS 响应头
        ws.send(new Uint8Array([0, 0]).buffer);

        // 发送剩余数据
        if (remaining.length > 0) {
          await targetConn.write(remaining);
        }

        // 从目标读数据转发给客户端
        (async () => {
          const buf = new Uint8Array(16384);
          try {
            while (true) {
              const n = await targetConn!.read(buf);
              if (n === null) break;
              if (ws.readyState === WebSocket.OPEN) {
                ws.send(buf.slice(0, n).buffer);
              }
            }
          } catch (_) {
            // ignore
          } finally {
            ws.close();
          }
        })();
      } catch (e) {
        console.error("Connect error:", e);
        ws.close(1011, "Connect failed");
      }
    } else {
      // 直接转发
      if (targetConn) {
        try {
          await targetConn.write(data);
        } catch (_) {
          ws.close();
        }
      }
    }
  };

  ws.onclose = () => {
    targetConn?.close();
  };

  ws.onerror = () => {
    targetConn?.close();
  };
}

Deno.serve((req: Request) => {
  const url = new URL(req.url);

  // 健康检查
  if (url.pathname === "/" || url.pathname === "/health") {
    return new Response("OK", { status: 200 });
  }

  // WebSocket 升级
  if (url.pathname === `/${UUID}`) {
    const upgrade = req.headers.get("upgrade");
    if (upgrade?.toLowerCase() === "websocket") {
      const { socket, response } = Deno.upgradeWebSocket(req);
      handleVless(socket);
      return response;
    }
  }

  return new Response("Not Found", { status: 404 });
});
