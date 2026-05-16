import asyncio
import struct
import time
import os


class RTMPServer:
    """轻量RTMP服务器, 接收OBS推流并通过回调输出FLV数据"""

    def __init__(self, host='0.0.0.0', port=1935):
        self.host = host
        self.port = port
        self.on_flv_header = None
        self.on_flv_tag = None
        self.on_connect = None
        self.on_disconnect = None
        self._server = None
        self._client_connected = False

    async def start(self):
        self._server = await asyncio.start_server(self._handle_client, self.host, self.port)
        return self._server

    async def stop(self):
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    async def _handle_client(self, reader, writer):
        if self._client_connected:
            writer.close()
            return
        self._client_connected = True
        addr = writer.get_extra_info('peername')
        print(f"[RTMP] 推流端连接: {addr}")
        try:
            await self._handshake(reader, writer)
            await self._process(reader, writer)
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        except Exception as e:
            print(f"[RTMP] 错误: {e}")
        finally:
            self._client_connected = False
            print(f"[RTMP] 推流端断开: {addr}")
            if self.on_disconnect:
                await self.on_disconnect()
            writer.close()

    async def _handshake(self, reader, writer):
        c0 = await reader.readexactly(1)
        c1 = await reader.readexactly(1536)
        s0 = b'\x03'
        s1 = struct.pack('>I', int(time.time())) + b'\x00\x00\x00\x00' + os.urandom(1528)
        s2 = c1[:4] + struct.pack('>I', int(time.time())) + c1[8:]
        writer.write(s0 + s1 + s2)
        await writer.drain()
        await reader.readexactly(1536)

    async def _process(self, reader, writer):
        chunk_size = 128
        # 每个cs_id维护: ts(绝对时间戳), delta(上次增量), len, type, sid, buf
        chunks = {}
        published = False

        while True:
            basic = await reader.readexactly(1)
            fmt = (basic[0] >> 6) & 0x03
            cs_id = basic[0] & 0x3F

            if cs_id == 0:
                b = await reader.readexactly(1)
                cs_id = b[0] + 64
            elif cs_id == 1:
                b = await reader.readexactly(2)
                cs_id = struct.unpack('<H', b)[0] + 64

            if cs_id not in chunks:
                chunks[cs_id] = {'ts': 0, 'delta': 0, 'len': 0, 'type': 0, 'sid': 0, 'buf': b'', 'got_msg': False}

            ch = chunks[cs_id]
            is_new_msg = len(ch['buf']) == 0 or ch['got_msg']

            if fmt == 0:
                hdr = await reader.readexactly(11)
                ts_field = struct.unpack('>I', b'\x00' + hdr[0:3])[0]
                ch['len'] = struct.unpack('>I', b'\x00' + hdr[3:6])[0]
                ch['type'] = hdr[6]
                ch['sid'] = struct.unpack('<I', hdr[7:11])[0]
                if ts_field == 0xFFFFFF:
                    ext = await reader.readexactly(4)
                    ch['ts'] = struct.unpack('>I', ext)[0]
                else:
                    ch['ts'] = ts_field
                ch['delta'] = 0
                ch['buf'] = b''
                ch['got_msg'] = False
            elif fmt == 1:
                hdr = await reader.readexactly(7)
                delta_field = struct.unpack('>I', b'\x00' + hdr[0:3])[0]
                ch['len'] = struct.unpack('>I', b'\x00' + hdr[3:6])[0]
                ch['type'] = hdr[6]
                if delta_field == 0xFFFFFF:
                    ext = await reader.readexactly(4)
                    delta_field = struct.unpack('>I', ext)[0]
                ch['delta'] = delta_field
                ch['ts'] += delta_field
                ch['buf'] = b''
                ch['got_msg'] = False
            elif fmt == 2:
                hdr = await reader.readexactly(3)
                delta_field = struct.unpack('>I', b'\x00' + hdr[0:3])[0]
                if delta_field == 0xFFFFFF:
                    ext = await reader.readexactly(4)
                    delta_field = struct.unpack('>I', ext)[0]
                ch['delta'] = delta_field
                ch['ts'] += delta_field
                ch['buf'] = b''
                ch['got_msg'] = False
            elif fmt == 3:
                # fmt3: 如果是新消息开始, 加上delta; 如果是续传chunk, 不加
                if is_new_msg:
                    ch['ts'] += ch['delta']
                    ch['buf'] = b''
                    ch['got_msg'] = False

            remaining = ch['len'] - len(ch['buf'])
            to_read = min(remaining, chunk_size)
            if to_read > 0:
                data = await reader.readexactly(to_read)
                ch['buf'] += data

            if len(ch['buf']) >= ch['len']:
                ch['got_msg'] = True
                msg_type = ch['type']
                msg_data = ch['buf']
                timestamp = ch['ts']

                if msg_type == 1:
                    chunk_size = struct.unpack('>I', msg_data[:4])[0]
                elif msg_type == 20:
                    await self._handle_cmd(msg_data, writer)
                    cmd = self._peek_cmd(msg_data)
                    if cmd == 'publish':
                        published = True
                        if self.on_connect:
                            await self.on_connect()
                elif published and msg_type in (8, 9, 18):
                    if self.on_flv_tag:
                        await self.on_flv_tag(msg_type, timestamp, msg_data)

    def _peek_cmd(self, data):
        if len(data) < 3:
            return None
        if data[0] != 0x02:
            return None
        slen = struct.unpack('>H', data[1:3])[0]
        if len(data) < 3 + slen:
            return None
        return data[3:3+slen].decode('utf-8', errors='replace')

    async def _handle_cmd(self, data, writer):
        cmd = self._peek_cmd(data)
        if not cmd:
            return

        if cmd == 'connect':
            await self._send_win_ack(writer, 5000000)
            await self._send_peer_bw(writer, 5000000)
            await self._send_chunk_size(writer, 4096)
            resp = self._amf_str('_result') + self._amf_num(1.0)
            resp += self._amf_obj({'fmsVer': 'FMS/3,0,1,123', 'capabilities': 31.0})
            resp += self._amf_obj({'level': 'status', 'code': 'NetConnection.Connect.Success', 'description': 'Connection succeeded.', 'objectEncoding': 0.0})
            await self._send_msg(writer, 3, 20, 0, resp)
        elif cmd == 'releaseStream':
            tid = self._get_tid(data)
            resp = self._amf_str('_result') + self._amf_num(tid) + b'\x05'
            await self._send_msg(writer, 3, 20, 0, resp)
        elif cmd == 'FCPublish':
            tid = self._get_tid(data)
            resp = self._amf_str('_result') + self._amf_num(tid) + b'\x05'
            await self._send_msg(writer, 3, 20, 0, resp)
        elif cmd == 'createStream':
            tid = self._get_tid(data)
            resp = self._amf_str('_result') + self._amf_num(tid) + b'\x05' + self._amf_num(1.0)
            await self._send_msg(writer, 3, 20, 0, resp)
        elif cmd == 'publish':
            resp = self._amf_str('onStatus') + self._amf_num(0.0) + b'\x05'
            resp += self._amf_obj({'level': 'status', 'code': 'NetStream.Publish.Start', 'description': 'Start publishing'})
            await self._send_msg(writer, 5, 20, 1, resp)

    def _get_tid(self, data):
        offset = 1
        slen = struct.unpack('>H', data[1:3])[0]
        offset = 3 + slen
        if offset < len(data) and data[offset] == 0x00:
            return struct.unpack('>d', data[offset+1:offset+9])[0]
        return 1.0

    def _amf_str(self, s):
        b = s.encode('utf-8')
        return b'\x02' + struct.pack('>H', len(b)) + b

    def _amf_num(self, n):
        return b'\x00' + struct.pack('>d', n)

    def _amf_obj(self, obj):
        result = b'\x03'
        for k, v in obj.items():
            kb = k.encode('utf-8')
            result += struct.pack('>H', len(kb)) + kb
            if isinstance(v, (int, float)):
                result += self._amf_num(v)
            elif isinstance(v, str):
                result += self._amf_str(v)
        result += b'\x00\x00\x09'
        return result

    async def _send_msg(self, writer, cs_id, msg_type, stream_id, data):
        hdr = bytes([((0 & 0x03) << 6) | (cs_id & 0x3F)])
        hdr += b'\x00\x00\x00'
        hdr += struct.pack('>I', len(data))[1:]
        hdr += bytes([msg_type])
        hdr += struct.pack('<I', stream_id)
        writer.write(hdr + data)
        await writer.drain()

    async def _send_win_ack(self, writer, size):
        await self._send_msg(writer, 2, 5, 0, struct.pack('>I', size))

    async def _send_peer_bw(self, writer, size):
        await self._send_msg(writer, 2, 6, 0, struct.pack('>I', size) + b'\x02')

    async def _send_chunk_size(self, writer, size):
        await self._send_msg(writer, 2, 1, 0, struct.pack('>I', size))
