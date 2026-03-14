#!/usr/bin/env python3

import argparse
import os
import socket
import struct
import subprocess
import sys
import time
import zlib
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, List, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent
PROTOBUF_PYTHON_ROOT = Path(
    os.environ.get("MMOSERVER_PROTOBUF_PYTHON_ROOT", "/tmp/mmo_protobuf_deps/root/usr/lib/python3/dist-packages")
)

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if PROTOBUF_PYTHON_ROOT.exists() and str(PROTOBUF_PYTHON_ROOT) not in sys.path:
    sys.path.insert(0, str(PROTOBUF_PYTHON_ROOT))

try:
    from google.protobuf.message import DecodeError
    from proto import payload_pb2
except ModuleNotFoundError as exc:
    raise SystemExit(
        "protobuf python runtime not found; run scripts/bootstrap_protobuf_deps.sh "
        "or set MMOSERVER_PROTOBUF_PYTHON_ROOT"
    ) from exc


MAGIC = 0xCAFE
VERSION = 1
HEADER_SIZE = 17
MAX_BODY_LEN = 64 * 1024


CMD_LOGIN_REQ = 1001
CMD_LOGIN_RESP = 1002
CMD_HEARTBEAT_REQ = 1003
CMD_HEARTBEAT_RESP = 1004
CMD_MATCH_JOIN_REQ = 2001
CMD_MATCH_JOIN_RESP = 2002
CMD_MATCH_CANCEL_REQ = 2003
CMD_MATCH_CANCEL_RESP = 2004
CMD_MATCH_SUCCESS_PUSH = 2005
CMD_FRIEND_APPLY_REQ = 3001
CMD_FRIEND_APPLY_RESP = 3002
CMD_FRIEND_ACCEPT_REQ = 3003
CMD_FRIEND_ACCEPT_RESP = 3004
CMD_FRIEND_LIST_REQ = 3005
CMD_FRIEND_LIST_RESP = 3006
CMD_FRIEND_STATUS_PUSH = 3007
CMD_CHAT_SEND_REQ = 4001
CMD_CHAT_SEND_RESP = 4002
CMD_CHAT_PUSH = 4003
CMD_MAIL_LIST_REQ = 5001
CMD_MAIL_LIST_RESP = 5002
CMD_RANK_TOP_REQ = 6001
CMD_RANK_TOP_RESP = 6002
CMD_ANNOUNCEMENT_PUSH = 7001
CMD_ERROR_RESP = 9000


@dataclass
class Message:
    cmd_id: int
    sequence: int
    payload: Dict[str, str]
    raw_body: bytes


class ProtocolError(RuntimeError):
    pass


class ServerError(RuntimeError):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(f"server error {code}: {message}")
        self.code = code
        self.message = message


def serialize_payload(payload: Dict[str, str]) -> bytes:
    envelope = payload_pb2.PayloadEnvelope()
    envelope.fields.update({str(key): str(value) for key, value in payload.items()})
    return envelope.SerializeToString()


def parse_payload(body: bytes) -> Dict[str, str]:
    envelope = payload_pb2.PayloadEnvelope()
    try:
        envelope.ParseFromString(body)
    except DecodeError as exc:
        raise ProtocolError(f"invalid protobuf payload: {exc}") from exc
    return dict(envelope.fields)


def encode_frame(cmd_id: int, sequence: int, payload: Dict[str, str]) -> bytes:
    body = serialize_payload(payload)
    checksum = zlib.crc32(body) & 0xFFFFFFFF
    header = struct.pack("!H B H I I I", MAGIC, VERSION, cmd_id, sequence, len(body), checksum)
    return header + body


def decode_frame(buffer: bytearray) -> Optional[Message]:
    if len(buffer) < HEADER_SIZE:
        return None

    magic, version, cmd_id, sequence, body_len, checksum = struct.unpack("!H B H I I I", buffer[:HEADER_SIZE])
    if magic != MAGIC:
        raise ProtocolError(f"invalid magic: {magic:#x}")
    if version != VERSION:
        raise ProtocolError(f"unsupported version: {version}")
    if body_len > MAX_BODY_LEN:
        raise ProtocolError(f"body too large: {body_len}")
    if len(buffer) < HEADER_SIZE + body_len:
        return None

    body = bytes(buffer[HEADER_SIZE : HEADER_SIZE + body_len])
    del buffer[: HEADER_SIZE + body_len]

    if (zlib.crc32(body) & 0xFFFFFFFF) != checksum:
        raise ProtocolError("checksum mismatch")
    return Message(cmd_id=cmd_id, sequence=sequence, payload=parse_payload(body), raw_body=body)


def parse_u64_list(value: str) -> List[int]:
    if not value:
        return []
    return [int(item) for item in value.split(",") if item]


def parse_rank_items(value: str) -> List[Dict[str, int]]:
    items: List[Dict[str, int]] = []
    if not value:
        return items
    for chunk in value.split("|"):
        if not chunk:
            continue
        uid, score, rank = chunk.split(":")
        items.append({"uid": int(uid), "score": int(score), "rank": int(rank)})
    return items


def parse_mail_items(value: str) -> List[Dict[str, str]]:
    items: List[Dict[str, str]] = []
    if not value:
        return items
    for chunk in value.split("|"):
        if not chunk:
            continue
        mail_id, title, status = chunk.split(":", 2)
        items.append({"mail_id": mail_id, "title": title, "status": status})
    return items


class MmoClient:
    def __init__(self, host: str, port: int, timeout: float = 20.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.socket: Optional[socket.socket] = None
        self.buffer = bytearray()
        self.sequence = 1
        self.uid: Optional[int] = None
        self.session_key: Optional[str] = None
        self.pending_by_cmd: Dict[int, List[Message]] = defaultdict(list)

    def connect(self) -> None:
        if self.socket is not None:
            return
        self.socket = socket.create_connection((self.host, self.port), timeout=self.timeout)
        self.socket.settimeout(self.timeout)

    def close(self) -> None:
        if self.socket is None:
            return
        try:
            self.socket.close()
        finally:
            self.socket = None

    def _next_sequence(self) -> int:
        current = self.sequence
        self.sequence += 1
        return current

    def _send(self, cmd_id: int, sequence: int, payload: Dict[str, str]) -> None:
        if self.socket is None:
            raise RuntimeError("socket not connected")
        self.socket.sendall(encode_frame(cmd_id, sequence, payload))

    def _recv_one(self, timeout: float) -> Message:
        deadline = time.time() + timeout
        while True:
            decoded = decode_frame(self.buffer)
            if decoded is not None:
                return decoded

            if self.socket is None:
                raise RuntimeError("socket not connected")

            remaining = deadline - time.time()
            if remaining <= 0:
                raise TimeoutError("timed out waiting for frame")

            self.socket.settimeout(remaining)
            chunk = self.socket.recv(4096)
            if not chunk:
                raise ConnectionError("server closed connection")
            self.buffer.extend(chunk)

    def _queue_or_raise(self, message: Message) -> None:
        if message.cmd_id == CMD_ERROR_RESP:
            code = int(message.payload.get("code", "0"))
            raise ServerError(code, message.payload.get("message", "unknown"))
        self.pending_by_cmd[message.cmd_id].append(message)

    def request(self, cmd_id: int, expected_cmd: int, payload: Dict[str, str], timeout: Optional[float] = None) -> Message:
        sequence = self._next_sequence()
        self._send(cmd_id, sequence, payload)

        deadline = time.time() + (timeout if timeout is not None else self.timeout)
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                raise TimeoutError(f"timed out waiting for response cmd={expected_cmd}")
            message = self._recv_one(remaining)
            if message.cmd_id == CMD_ERROR_RESP and message.sequence == sequence:
                code = int(message.payload.get("code", "0"))
                raise ServerError(code, message.payload.get("message", "unknown"))
            if message.sequence == sequence and message.cmd_id == expected_cmd:
                return message
            self._queue_or_raise(message)

    def wait_for_cmd(
        self,
        cmd_id: int,
        timeout: float,
        predicate: Optional[Callable[[Message], bool]] = None,
    ) -> Message:
        predicate = predicate or (lambda _: True)
        queued = self.pending_by_cmd[cmd_id]
        for index, message in enumerate(queued):
            if predicate(message):
                del queued[index]
                return message

        deadline = time.time() + timeout
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                raise TimeoutError(f"timed out waiting for cmd={cmd_id}")
            message = self._recv_one(remaining)
            if message.cmd_id == CMD_ERROR_RESP:
                code = int(message.payload.get("code", "0"))
                raise ServerError(code, message.payload.get("message", "unknown"))
            if message.cmd_id == cmd_id and predicate(message):
                return message
            self.pending_by_cmd[message.cmd_id].append(message)

    def login(self, uid: int, token: str) -> Message:
        response = self.request(
            CMD_LOGIN_REQ,
            CMD_LOGIN_RESP,
            {"uid": str(uid), "token": token},
        )
        self.uid = uid
        self.session_key = response.payload["session_key"]
        return response

    def heartbeat(self) -> Message:
        return self.request(
            CMD_HEARTBEAT_REQ,
            CMD_HEARTBEAT_RESP,
            self._session_payload(),
        )

    def join_match(self, mode: str = "1v1") -> Message:
        payload = self._session_payload()
        payload["mode"] = mode
        return self.request(CMD_MATCH_JOIN_REQ, CMD_MATCH_JOIN_RESP, payload, timeout=max(5.0, self.timeout))

    def cancel_match(self) -> Message:
        return self.request(CMD_MATCH_CANCEL_REQ, CMD_MATCH_CANCEL_RESP, self._session_payload())

    def friend_apply(self, target_uid: int) -> Message:
        payload = self._session_payload()
        payload["target_uid"] = str(target_uid)
        return self.request(CMD_FRIEND_APPLY_REQ, CMD_FRIEND_APPLY_RESP, payload)

    def friend_accept(self, from_uid: int) -> Message:
        payload = self._session_payload()
        payload["from_uid"] = str(from_uid)
        return self.request(CMD_FRIEND_ACCEPT_REQ, CMD_FRIEND_ACCEPT_RESP, payload)

    def friend_list(self) -> Message:
        return self.request(CMD_FRIEND_LIST_REQ, CMD_FRIEND_LIST_RESP, self._session_payload())

    def chat_private(self, to_uid: int, content: str) -> Message:
        payload = self._session_payload()
        payload.update({"channel": "private", "to_uid": str(to_uid), "content": content})
        return self.request(CMD_CHAT_SEND_REQ, CMD_CHAT_SEND_RESP, payload)

    def chat_room(self, room_id: int, content: str) -> Message:
        payload = self._session_payload()
        payload.update({"channel": "room", "room_id": str(room_id), "content": content})
        return self.request(CMD_CHAT_SEND_REQ, CMD_CHAT_SEND_RESP, payload)

    def mail_list(self) -> Message:
        return self.request(CMD_MAIL_LIST_REQ, CMD_MAIL_LIST_RESP, self._session_payload())

    def rank_top(self, limit: int = 10) -> Message:
        payload = {"limit": str(limit)}
        if self.uid is not None:
            payload["uid"] = str(self.uid)
        return self.request(CMD_RANK_TOP_REQ, CMD_RANK_TOP_RESP, payload)

    def _session_payload(self) -> Dict[str, str]:
        if self.uid is None or self.session_key is None:
            raise RuntimeError("login required before sending session-authenticated command")
        return {"uid": str(self.uid), "session_key": self.session_key}


def issue_token(server_binary: str, uid: int) -> str:
    completed = subprocess.run(
        [server_binary, "--issue-token", str(uid)],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


def print_step(message: str) -> None:
    print(f"[STEP] {message}", flush=True)


def print_ok(message: str) -> None:
    print(f"[ OK ] {message}", flush=True)


def run_smoke(args: argparse.Namespace) -> int:
    uid_a = args.uid_a
    uid_b = args.uid_b

    print_step("issuing login tokens")
    token_a = issue_token(args.server_binary, uid_a)
    token_b = issue_token(args.server_binary, uid_b)
    print_ok(f"token issued for {uid_a} and {uid_b}")

    client_a = MmoClient(args.host, args.port, timeout=args.timeout)
    client_b = MmoClient(args.host, args.port, timeout=args.timeout)
    try:
        print_step("connecting two mock clients")
        client_a.connect()
        client_b.connect()
        client_a.login(uid_a, token_a)
        client_b.login(uid_b, token_b)
        print_ok("both clients logged in")

        client_a.heartbeat()
        client_b.heartbeat()
        print_ok("heartbeat acknowledged")

        print_step("testing friend request flow")
        client_a.friend_apply(uid_b)
        client_b.friend_accept(uid_a)
        friend_list = client_a.friend_list()
        friends = parse_u64_list(friend_list.payload.get("friends", ""))
        if uid_b not in friends:
            raise RuntimeError(f"friend list missing uid {uid_b}")
        print_ok("friend apply/accept/list passed")

        print_step("testing private chat delivery")
        chat_text = "hello-from-mock-client"
        client_a.chat_private(uid_b, chat_text)
        private_push = client_b.wait_for_cmd(
            CMD_CHAT_PUSH,
            timeout=args.timeout,
            predicate=lambda msg: msg.payload.get("channel") == "private"
            and msg.payload.get("from_uid") == str(uid_a)
            and msg.payload.get("content") == chat_text,
        )
        if private_push.payload.get("content") != chat_text:
            raise RuntimeError("private chat content mismatch")
        print_ok("private chat push received")

        print_step("testing mail list")
        time.sleep(args.mail_wait)
        mail_list = client_b.mail_list()
        mail_items = parse_mail_items(mail_list.payload.get("items", ""))
        if not mail_items:
            raise RuntimeError("mail list is empty")
        print_ok(f"mail list returned {len(mail_items)} item(s)")

        print_step("testing leaderboard query")
        rank_resp = client_a.rank_top(limit=3)
        rank_items = parse_rank_items(rank_resp.payload.get("items", ""))
        if not rank_items:
            raise RuntimeError("rank list is empty")
        print_ok(f"leaderboard top uid={rank_items[0]['uid']} score={rank_items[0]['score']}")

        print_step("testing matchmaking and room push")
        client_a.join_match(mode=args.mode)
        client_b.join_match(mode=args.mode)
        match_push_a = client_a.wait_for_cmd(CMD_MATCH_SUCCESS_PUSH, timeout=args.match_timeout)
        match_push_b = client_b.wait_for_cmd(CMD_MATCH_SUCCESS_PUSH, timeout=args.match_timeout)
        room_id_a = match_push_a.payload.get("room_id")
        room_id_b = match_push_b.payload.get("room_id")
        if not room_id_a or room_id_a != room_id_b:
            raise RuntimeError("match success room_id mismatch")
        print_ok(f"match success room_id={room_id_a}")

        print_step("testing room chat delivery")
        room_text = "room-chat-from-a"
        client_a.chat_room(int(room_id_a), room_text)
        room_push_b = client_b.wait_for_cmd(
            CMD_CHAT_PUSH,
            timeout=args.timeout,
            predicate=lambda msg: msg.payload.get("channel") == "room"
            and msg.payload.get("room_id") == room_id_a
            and msg.payload.get("content") == room_text,
        )
        if room_push_b.payload.get("content") != room_text:
            raise RuntimeError("room chat content mismatch")
        print_ok("room chat push received")

    finally:
        client_a.close()
        client_b.close()

    print("\nSMOKE TEST PASSED")
    return 0


def run_issue_token(args: argparse.Namespace) -> int:
    print(issue_token(args.server_binary, args.uid))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="MMOServer mock client and smoke test tool")
    subparsers = parser.add_subparsers(dest="command", required=True)

    token_parser = subparsers.add_parser("issue-token", help="issue a login token by invoking the server binary")
    token_parser.add_argument("--server-binary", default="./build/mmo_server")
    token_parser.add_argument("--uid", type=int, required=True)
    token_parser.set_defaults(func=run_issue_token)

    smoke_parser = subparsers.add_parser("smoke", help="run a two-client end-to-end smoke test")
    smoke_parser.add_argument("--host", default="127.0.0.1")
    smoke_parser.add_argument("--port", type=int, default=7777)
    smoke_parser.add_argument("--server-binary", default="./build/mmo_server")
    smoke_parser.add_argument("--uid-a", type=int, default=10001)
    smoke_parser.add_argument("--uid-b", type=int, default=10002)
    smoke_parser.add_argument("--mode", default="1v1")
    smoke_parser.add_argument("--timeout", type=float, default=20.0)
    smoke_parser.add_argument("--match-timeout", type=float, default=25.0)
    smoke_parser.add_argument("--mail-wait", type=float, default=2.0)
    smoke_parser.set_defaults(func=run_smoke)

    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    try:
        return args.func(args)
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr.strip() if exc.stderr else ""
        stdout = exc.stdout.strip() if exc.stdout else ""
        detail = stderr or stdout or str(exc)
        print(f"command failed: {detail}", file=sys.stderr)
        return 1
    except (ConnectionError, OSError, ProtocolError, RuntimeError, ServerError, TimeoutError) as exc:
        print(f"mock client failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
