#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Simple End-User GUI for IT4062 Project 16 (Publish/Subscribe Framework).

Designed for everyday users, teammates, and live demos:
- Clean, light, intuitive layout (Connect -> Subscribe Topic -> Send & Receive Messages)
- Zero external dependencies (Python standard library + gui/pubsub_core.py)
- Multi-user session isolation per browser tab (sessionStorage):
  * Run locally on Windows/macOS/Linux: python gui/simple_gui.py --broker-host 103.82.193.169
  * Or host directly on VPS (--host 0.0.0.0 --port 8081 --broker-host 127.0.0.1 --no-browser)
    so multiple people can open http://<VPS_IP>:8081 from any phone/laptop browser and chat
    through the C epoll Broker without installing anything!
"""

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sys
import threading
import time
import urllib.parse
import webbrowser

GUI_DIR = os.path.dirname(os.path.abspath(__file__))
if GUI_DIR not in sys.path:
    sys.path.insert(0, GUI_DIR)

from pubsub_core import PubSubSession  # noqa: E402


SIMPLE_HTML = r"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Pub/Sub Messenger — IT4062 Đề tài 16</title>
  <style>
    :root {
      --bg: #f1f5f9;
      --card: #ffffff;
      --border: #e2e8f0;
      --text: #0f172a;
      --muted: #64748b;
      --primary: #2563eb;
      --primary-hover: #1d4ed8;
      --green: #059669;
      --red: #dc2626;
      --soft-blue: #eff6ff;
      --soft-green: #ecfdf5;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
      background: var(--bg);
      color: var(--text);
      height: 100vh;
      display: flex;
      flex-direction: column;
    }
    header {
      background: #ffffff;
      border-bottom: 1px solid var(--border);
      padding: 12px 20px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      flex-wrap: wrap;
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 10px;
    }
    .logo {
      width: 34px;
      height: 34px;
      border-radius: 9px;
      background: linear-gradient(135deg, #2563eb, #0ea5e9);
      color: #fff;
      display: flex;
      align-items: center;
      justify-content: center;
      font-weight: 800;
      font-size: 15px;
    }
    .brand h1 { margin: 0; font-size: 16px; font-weight: 700; }
    .brand span { font-size: 12px; color: var(--muted); }
    .hdr-right { display: flex; align-items: center; gap: 10px; }

    .status-pill {
      padding: 5px 12px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 600;
      background: #f1f5f9;
      color: var(--muted);
      border: 1px solid var(--border);
    }
    .status-pill.ok {
      background: var(--soft-green);
      color: #047857;
      border-color: #a7f3d0;
    }

    .layout {
      flex: 1;
      min-height: 0;
      display: grid;
      grid-template-columns: 320px minmax(0, 1fr);
      gap: 14px;
      padding: 14px 18px;
      max-width: 1360px;
      width: 100%;
      margin: 0 auto;
    }
    @media (max-width: 860px) {
      body { height: auto; min-height: 100vh; }
      .layout { grid-template-columns: 1fr; }
    }

    .sidebar {
      display: flex;
      flex-direction: column;
      gap: 12px;
      min-height: 0;
      overflow-y: auto;
    }
    .card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 14px;
      box-shadow: 0 1px 3px rgba(15, 23, 42, 0.04);
    }
    .card h2 {
      margin: 0 0 10px;
      font-size: 14px;
      font-weight: 700;
      color: #1e293b;
      display: flex;
      align-items: center;
      justify-content: space-between;
    }

    .field { margin-bottom: 8px; }
    .field label {
      display: block;
      font-size: 11.5px;
      font-weight: 600;
      color: var(--muted);
      margin-bottom: 3px;
    }
    input, select {
      width: 100%;
      padding: 8px 10px;
      border: 1px solid #cbd5e1;
      border-radius: 8px;
      font-size: 13px;
      color: var(--text);
      background: #fff;
      outline: none;
    }
    input:focus, select:focus { border-color: var(--primary); box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.12); }

    .row { display: flex; gap: 8px; align-items: center; }
    button {
      border: none;
      border-radius: 8px;
      padding: 8px 13px;
      font-size: 13px;
      font-weight: 600;
      cursor: pointer;
      color: #fff;
      background: var(--primary);
      transition: background 0.15s;
      white-space: nowrap;
    }
    button:hover { background: var(--primary-hover); }
    button:disabled { opacity: 0.45; cursor: not-allowed; }
    .btn-green { background: var(--green); }
    .btn-green:hover { background: #047857; }
    .btn-red { background: var(--red); }
    .btn-red:hover { background: #b91c1c; }
    .btn-light {
      background: #f1f5f9;
      color: #334155;
      border: 1px solid #cbd5e1;
    }
    .btn-light:hover { background: #e2e8f0; }
    .btn-sm { padding: 5px 10px; font-size: 12px; }

    .topic-list {
      display: flex;
      flex-direction: column;
      gap: 6px;
      margin-top: 8px;
      max-height: 170px;
      overflow-y: auto;
    }
    .topic-item {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      padding: 7px 10px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: #f8fafc;
      font-size: 13px;
      cursor: pointer;
    }
    .topic-item.active {
      background: var(--soft-blue);
      border-color: #93c5fd;
      color: #1d4ed8;
      font-weight: 600;
    }
    .topic-item .meta { font-size: 11px; color: var(--muted); }
    .topic-del {
      background: transparent;
      color: #94a3b8;
      padding: 2px 6px;
      font-size: 14px;
    }
    .topic-del:hover { background: #fee2e2; color: #dc2626; }

    /* Main chat/feed panel */
    .main-card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 12px;
      display: flex;
      flex-direction: column;
      min-height: 500px;
      overflow: hidden;
      box-shadow: 0 1px 3px rgba(15, 23, 42, 0.04);
    }
    .feed-hdr {
      padding: 12px 16px;
      border-bottom: 1px solid var(--border);
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
      background: #f8fafc;
    }
    .feed-title { font-size: 14px; font-weight: 700; }
    .feed-stats { font-size: 12px; color: var(--muted); }

    .feed-body {
      flex: 1;
      padding: 16px;
      overflow-y: auto;
      display: flex;
      flex-direction: column;
      gap: 10px;
      background: #f8fafc;
    }
    .empty-state {
      margin: auto;
      text-align: center;
      color: var(--muted);
      font-size: 13.5px;
      max-width: 360px;
    }
    .msg-bubble {
      max-width: 82%;
      padding: 10px 13px;
      border-radius: 12px;
      background: #ffffff;
      border: 1px solid var(--border);
      align-self: flex-start;
      box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
    }
    .msg-bubble.mine {
      align-self: flex-end;
      background: var(--soft-blue);
      border-color: #bfdbfe;
    }
    .msg-bubble.sys {
      align-self: center;
      max-width: 92%;
      background: #f1f5f9;
      border: none;
      font-size: 12px;
      color: var(--muted);
      padding: 5px 12px;
    }
    .msg-meta {
      display: flex;
      align-items: center;
      gap: 8px;
      margin-bottom: 4px;
      font-size: 11px;
      color: var(--muted);
    }
    .msg-topic {
      background: #e0e7ff;
      color: #3730a3;
      padding: 1px 7px;
      border-radius: 999px;
      font-weight: 600;
    }
    .msg-text {
      font-size: 13.5px;
      color: var(--text);
      white-space: pre-wrap;
      word-break: break-word;
    }

    .composer {
      padding: 12px 14px;
      border-top: 1px solid var(--border);
      background: #ffffff;
      display: flex;
      gap: 8px;
      align-items: center;
      flex-wrap: wrap;
    }
    .composer .topic-input { width: 170px; flex: 0 0 auto; }
    .composer .msg-input { flex: 1; min-width: 200px; }

    .toast {
      position: fixed;
      right: 18px;
      bottom: 18px;
      background: #0f172a;
      color: #fff;
      padding: 9px 14px;
      border-radius: 9px;
      font-size: 13px;
      display: none;
      z-index: 99;
      box-shadow: 0 8px 20px rgba(0, 0, 0, 0.25);
    }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <div class="logo">PS</div>
      <div>
        <h1>Pub/Sub Client</h1>
        <span>Giao diện đơn giản • IT4062 Đề tài 16</span>
      </div>
    </div>
    <div class="hdr-right">
      <button class="btn-light btn-sm" id="btnPing" onclick="pingServer()" disabled>Kiểm tra Ping</button>
      <span id="statusPill" class="status-pill">Chưa kết nối</span>
    </div>
  </header>

  <div class="layout">
    <!-- SIDEBAR -->
    <aside class="sidebar">
      <!-- 1. Kết nối -->
      <div class="card">
        <h2>1. Kết nối máy chủ</h2>
        <div class="row" style="margin-bottom:8px">
          <div class="field" style="flex:2;margin:0">
            <label>Địa chỉ IP Server</label>
            <input id="inpHost" value="__DEFAULT_HOST__" placeholder="103.82.193.169" />
          </div>
          <div class="field" style="flex:1;margin:0">
            <label>Cổng</label>
            <input id="inpPort" type="number" value="__DEFAULT_PORT__" />
          </div>
        </div>
        <div class="field">
          <label>Tên của bạn (Client ID)</label>
          <div class="row">
            <input id="inpName" value="" placeholder="Ví dụ: tuan, tung, client1..." onkeydown="if(event.key==='Enter' && currentState && currentState.connected) doRename()" />
            <button id="btnRename" class="btn-light btn-sm" style="display:none" onclick="doRename()">Đổi tên</button>
          </div>
        </div>
        <div class="row">
          <button id="btnConnect" class="btn-green" style="flex:1" onclick="doConnect()">Kết nối</button>
          <button id="btnDisconnect" class="btn-red" style="display:none;flex:1" onclick="doDisconnect()">Ngắt kết nối</button>
        </div>
      </div>

      <!-- 2. Theo dõi Chủ đề -->
      <div class="card">
        <h2>2. Chủ đề đang theo dõi</h2>
        <div class="row">
          <input id="inpSubTopic" value="chat/chung" placeholder="Nhập tên chủ đề..." onkeydown="if(event.key==='Enter') doSubscribe()" />
          <button id="btnSub" class="btn-sm" onclick="doSubscribe()" disabled>+ Theo dõi</button>
        </div>
        <div id="myTopics" class="topic-list">
          <div style="font-size:12px;color:var(--muted)">Hãy kết nối và thêm chủ đề muốn nhận tin.</div>
        </div>
      </div>

      <!-- 3. Khám phá Topic trên Server -->
      <div class="card">
        <h2>
          <span>3. Chủ đề trên Server</span>
          <button class="btn-light btn-sm" id="btnRefreshTopics" onclick="loadServerTopics()" disabled>Làm mới</button>
        </h2>
        <div id="serverTopics" class="topic-list">
          <div style="font-size:12px;color:var(--muted)">Bấm "Làm mới" để xem các chủ đề đang có người dùng.</div>
        </div>
      </div>
    </aside>

    <!-- MAIN FEED & COMPOSER -->
    <section class="main-card">
      <div class="feed-hdr">
        <div>
          <div class="feed-title" id="feedTitle">Tất cả tin nhắn</div>
          <div class="feed-stats" id="feedStats">Đã gửi: 0 • Đã nhận: 0</div>
        </div>
        <div class="row">
          <select id="filterTopic" style="width:170px" onchange="renderMessages()">
            <option value="__ALL__">Xem tất cả chủ đề</option>
          </select>
          <button class="btn-light btn-sm" onclick="clearLocalView()">Xóa màn hình</button>
        </div>
      </div>

      <div id="feedBody" class="feed-body">
        <div class="empty-state">
          <b>Chào mừng bạn!</b><br/>
          1. Nhập tên của bạn ở cột bên trái và bấm <b>Kết nối</b>.<br/>
          2. Bấm <b>+ Theo dõi</b> một chủ đề (ví dụ <code>chat/chung</code>).<br/>
          3. Gõ tin nhắn ở ô bên dưới và nhấn <b>Enter</b> để gửi!
        </div>
      </div>

      <div class="composer">
        <input id="inpPubTopic" class="topic-input" value="chat/chung" placeholder="Chủ đề gửi..." />
        <input id="inpMsg" class="msg-input" placeholder="Nhập nội dung tin nhắn và nhấn Enter để gửi..." onkeydown="if(event.key==='Enter') doPublish()" disabled />
        <button id="btnSend" onclick="doPublish()" disabled>Gửi tin</button>
      </div>
    </section>
  </div>

  <div id="toast" class="toast"></div>

  <script>
    // Unique ID per browser tab so multiple people/tabs work completely independently
    let SID = sessionStorage.getItem("pubsub_simple_sid");
    if (!SID) {
      SID = "u_" + Math.random().toString(36).slice(2, 10) + "_" + Date.now().toString(36);
      sessionStorage.setItem("pubsub_simple_sid", SID);
    }

    const nameEl = document.getElementById("inpName");
    if (!nameEl.value) {
      nameEl.value = "user_" + SID.slice(2, 6);
    }

    let currentState = null;
    let clearedBeforeId = 0;

    function esc(s) {
      return String(s == null ? "" : s)
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#39;");
    }

    function showToast(msg, isErr) {
      const el = document.getElementById("toast");
      el.textContent = msg;
      el.style.background = isErr ? "#dc2626" : "#0f172a";
      el.style.display = "block";
      clearTimeout(window._t);
      window._t = setTimeout(() => { el.style.display = "none"; }, 3000);
    }

    async function api(path, body) {
      const res = await fetch(path, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(Object.assign({ sid: SID }, body || {})),
      });
      return res.json();
    }

    async function doConnect() {
      const host = document.getElementById("inpHost").value.trim() || "127.0.0.1";
      const port = parseInt(document.getElementById("inpPort").value, 10) || 9000;
      const name = document.getElementById("inpName").value.trim() || ("user_" + SID.slice(2, 6));
      const defaultTopic = document.getElementById("inpSubTopic").value.trim();

      document.getElementById("btnConnect").disabled = true;
      const r = await api("/api/connect", { host, port, name, topic: defaultTopic });
      document.getElementById("btnConnect").disabled = false;
      showToast(r.message, !r.ok);
      if (r.ok) {
        clearedBeforeId = 0;
        await pollState();
        loadServerTopics();
      }
    }

    async function doDisconnect() {
      await api("/api/disconnect");
      showToast("Đã ngắt kết nối.");
      pollState();
    }

    async function doRename() {
      const name = document.getElementById("inpName").value.trim();
      if (!name) return showToast("Hãy nhập tên mới!", true);
      const r = await api("/api/rename", { name });
      showToast(r.message, !r.ok);
      pollState();
    }

    async function doSubscribe(topicOverride) {
      const topic = (topicOverride != null ? topicOverride : document.getElementById("inpSubTopic").value).trim();
      if (!topic) return showToast("Hãy nhập tên chủ đề!", true);
      const r = await api("/api/subscribe", { topic });
      showToast(r.message, !r.ok);
      if (r.ok) {
        document.getElementById("inpPubTopic").value = topic;
        pollState();
        loadServerTopics();
      }
    }

    async function doUnsubscribe(topic) {
      const r = await api("/api/unsubscribe", { topic });
      showToast(r.message, !r.ok);
      pollState();
    }

    function selectTopic(topic) {
      document.getElementById("inpPubTopic").value = topic;
      const sel = document.getElementById("filterTopic");
      if ([...sel.options].some(o => o.value === topic)) {
        sel.value = topic;
      }
      renderMessages();
    }

    async function doPublish() {
      const topic = document.getElementById("inpPubTopic").value.trim();
      const text = document.getElementById("inpMsg").value.trim();
      if (!topic) return showToast("Hãy nhập chủ đề muốn gửi!", true);
      if (!text) return;
      document.getElementById("inpMsg").value = "";
      const r = await api("/api/publish", { topic, text });
      if (!r.ok) {
        showToast(r.message || "Gửi thất bại", true);
      }
      pollState();
    }

    async function pingServer() {
      const r = await api("/api/ping");
      if (r.ok) {
        showToast("Server phản hồi PONG (" + r.rtt_ms.toFixed(1) + " ms)");
      } else {
        showToast(r.message || "Ping thất bại", true);
      }
    }

    async function loadServerTopics() {
      const r = await api("/api/topics");
      const box = document.getElementById("serverTopics");
      if (!r.ok) {
        return;
      }
      const list = r.topics || [];
      if (list.length === 0) {
        box.innerHTML = '<div style="font-size:12px;color:var(--muted)">Chưa có chủ đề nào hoạt động.</div>';
        return;
      }
      box.innerHTML = list.map(t =>
        '<div class="topic-item">' +
          '<div><div>' + esc(t.topic) + '</div><div class="meta">' + esc(t.subscribers) + ' người • ' + esc(t.published) + ' tin</div></div>' +
          '<button class="btn-light btn-sm" onclick="event.stopPropagation(); doSubscribe(\'' + esc(t.topic).replace(/'/g, "") + '\')">Tham gia</button>' +
        '</div>'
      ).join("");
    }

    function clearLocalView() {
      if (currentState && currentState.messages && currentState.messages.length > 0) {
        clearedBeforeId = currentState.messages[currentState.messages.length - 1].id;
      }
      renderMessages();
    }

    function renderMessages() {
      const body = document.getElementById("feedBody");
      const filter = document.getElementById("filterTopic").value;
      document.getElementById("feedTitle").textContent =
        filter === "__ALL__" ? "Tất cả tin nhắn" : ("Chủ đề: " + filter);

      if (!currentState) return;
      const msgs = (currentState.messages || []).filter(m =>
        m.id > clearedBeforeId && (filter === "__ALL__" || !m.topic || m.topic === filter)
      );

      if (msgs.length === 0) {
        body.innerHTML = '<div class="empty-state">Chưa có tin nhắn nào trong khung hiển thị này.</div>';
        return;
      }

      const nearBottom = (body.scrollHeight - body.scrollTop - body.clientHeight) < 60;
      body.innerHTML = msgs.map(m => {
        if (m.kind === "sys") {
          return '<div class="msg-bubble sys">[' + esc(m.time) + '] ' + esc(m.text) + '</div>';
        }
        const cls = m.mine ? "msg-bubble mine" : "msg-bubble";
        return (
          '<div class="' + cls + '">' +
            '<div class="msg-meta">' +
              '<span class="msg-topic">' + esc(m.topic) + '</span>' +
              '<span>' + esc(m.sender || (m.mine ? "Bạn" : "Tin đến")) + '</span>' +
              '<span>• ' + esc(m.time) + '</span>' +
            '</div>' +
            '<div class="msg-text">' + esc(m.text) + '</div>' +
          '</div>'
        );
      }).join("");

      if (nearBottom) body.scrollTop = body.scrollHeight;
    }

    async function pollState() {
      try {
        const res = await fetch("/api/state?sid=" + encodeURIComponent(SID));
        const st = await res.json();
        currentState = st;

        const connected = !!st.connected;
        const pill = document.getElementById("statusPill");
        pill.className = "status-pill" + (connected ? " ok" : "");
        pill.textContent = connected
          ? ("Đã kết nối • " + st.name + " @ " + st.host + ":" + st.port)
          : "Chưa kết nối";

        document.getElementById("btnConnect").style.display = connected ? "none" : "block";
        document.getElementById("btnDisconnect").style.display = connected ? "block" : "none";
        document.getElementById("btnRename").style.display = connected ? "inline-block" : "none";
        document.getElementById("inpHost").disabled = connected;
        document.getElementById("inpPort").disabled = connected;
        document.getElementById("btnSub").disabled = !connected;
        document.getElementById("btnRefreshTopics").disabled = !connected;
        document.getElementById("btnPing").disabled = !connected;
        document.getElementById("inpMsg").disabled = !connected;
        document.getElementById("btnSend").disabled = !connected;

        document.getElementById("feedStats").textContent =
          "Đã gửi: " + st.msgs_sent + " • Đã nhận: " + st.msgs_received;

        // Render subscribed topics & update filter select
        const myBox = document.getElementById("myTopics");
        const topics = st.topics || [];
        const activePubTopic = document.getElementById("inpPubTopic").value.trim();

        if (topics.length === 0) {
          myBox.innerHTML = '<div style="font-size:12px;color:var(--muted)">Chưa theo dõi chủ đề nào.</div>';
        } else {
          myBox.innerHTML = topics.map(t =>
            '<div class="topic-item ' + (t === activePubTopic ? 'active' : '') + '" onclick="selectTopic(\'' + esc(t).replace(/'/g, "") + '\')">' +
              '<span># ' + esc(t) + '</span>' +
              '<button class="topic-del" title="Hủy theo dõi" onclick="event.stopPropagation(); doUnsubscribe(\'' + esc(t).replace(/'/g, "") + '\')">&times;</button>' +
            '</div>'
          ).join("");
        }

        const sel = document.getElementById("filterTopic");
        const prevVal = sel.value;
        const opts = ['<option value="__ALL__">Xem tất cả chủ đề</option>'].concat(
          topics.map(t => '<option value="' + esc(t) + '"># ' + esc(t) + '</option>')
        );
        if (sel.innerHTML !== opts.join("")) {
          sel.innerHTML = opts.join("");
          sel.value = topics.includes(prevVal) ? prevVal : "__ALL__";
        }

        renderMessages();
      } catch (e) {
        // Ignore transient network poll errors
      }
    }

    setInterval(pollState, 450);
    pollState();
  </script>
</body>
</html>
"""


class SimpleUserSession:
    """Wraps 1 subscriber socket + 1 publisher socket cleanly behind one user identity."""

    def __init__(self, sid: str):
        self.sid = sid
        self.lock = threading.Lock()
        self.last_seen = time.monotonic()
        self.name = "user"
        self.host = "127.0.0.1"
        self.port = 9000
        self.pub = PubSubSession(f"{sid}_pub", is_subscriber=False, max_logs=60)
        self.sub = PubSubSession(f"{sid}_sub", is_subscriber=True, max_logs=200)
        self._last_sub_log_id = 0
        self._msg_seq = 0
        self.messages = []  # list of clean UI message dicts

    def touch(self):
        self.last_seen = time.monotonic()

    def _add_ui_msg(self, kind: str, text: str, topic: str = "", sender: str = "", mine: bool = False):
        self._msg_seq += 1
        self.messages.append({
            "id": self._msg_seq,
            "time": time.strftime("%H:%M:%S"),
            "kind": kind,
            "topic": topic,
            "sender": sender,
            "mine": mine,
            "text": text,
        })
        if len(self.messages) > 200:
            self.messages = self.messages[-150:]

    def connect(self, host: str, port: int, name: str, initial_topic: str = ""):
        self.touch()
        name = (name or "user").strip()[:48]
        ok_sub, m_sub = self.sub.connect(host, port, name, delay_ms=0)
        if not ok_sub:
            return False, f"Không kết nối được tới {host}:{port}: {m_sub}"
        ok_pub, m_pub = self.pub.connect(host, port, f"{name}_pub")
        if not ok_pub:
            self.sub.disconnect()
            return False, f"Không mở được kênh gửi tới {host}:{port}: {m_pub}"

        with self.lock:
            self.name = name
            self.host = host
            self.port = int(port)
            self._last_sub_log_id = 0
            self.messages.clear()
            self._add_ui_msg("sys", f"Đã kết nối thành công tới {host}:{port} với tên '{name}'.")

        if initial_topic:
            ok_t, msg_t = self.subscribe(initial_topic)
            if ok_t:
                return True, f"Đã kết nối & theo dõi chủ đề '{initial_topic}'!"
            return True, f"Đã kết nối, nhưng chưa theo dõi được '{initial_topic}': {msg_t}"
        return True, f"Đã kết nối thành công tới {host}:{port}!"

    def disconnect(self):
        self.touch()
        was = self.sub.connected or self.pub.connected
        self.pub.disconnect()
        self.sub.disconnect()
        if was:
            with self.lock:
                self._add_ui_msg("sys", "Bạn đã ngắt kết nối khỏi máy chủ.")

    def rename(self, new_name: str):
        self.touch()
        new_name = (new_name or "").strip()[:48]
        if not new_name:
            return False, "Tên mới không được để trống."
        if not (self.sub.connected and self.pub.connected):
            return False, "Bạn chưa kết nối tới máy chủ."
        old_name = self.name
        if new_name == old_name:
            return True, f"Bạn đang dùng tên '{new_name}' rồi."
        ok1, m1 = self.sub.rename(new_name)
        if not ok1:
            return False, f"Đổi tên thất bại: {m1}"
        ok2, m2 = self.pub.rename(f"{new_name}_pub")
        if not ok2:
            return False, f"Đổi tên kênh gửi thất bại: {m2}"
        with self.lock:
            self.name = new_name
            self._add_ui_msg("sys", f"Đã đổi tên từ '{old_name}' sang '{new_name}' (giữ nguyên kết nối & chủ đề).")
        return True, f"Đã đổi tên thành '{new_name}'!"

    def subscribe(self, topic: str):
        self.touch()
        ok, msg = self.sub.subscribe(topic)
        if ok:
            with self.lock:
                self._add_ui_msg("sys", f"Đã theo dõi chủ đề '{topic}'.", topic=topic)
        return ok, msg

    def unsubscribe(self, topic: str):
        self.touch()
        ok, msg = self.sub.unsubscribe(topic)
        if ok:
            with self.lock:
                self._add_ui_msg("sys", f"Đã hủy theo dõi chủ đề '{topic}'.", topic=topic)
        return ok, msg

    def publish(self, topic: str, text: str):
        self.touch()
        # Prefix sender display cleanly so other users see who sent the message
        wire_payload = f"[{self.name}] {text}"
        ok, ack_msg, _ = self.pub.publish(topic, wire_payload)
        if ok:
            # If user is NOT subscribed to this topic themselves, still show their outgoing bubble
            sub_snap = self.sub.snapshot()
            if topic not in sub_snap["topics"]:
                with self.lock:
                    self._add_ui_msg("msg", text, topic=topic, sender=f"{self.name} (Bạn)", mine=True)
        return ok, ack_msg

    def _sync_incoming(self):
        snap = self.sub.snapshot()
        with self.lock:
            for item in snap["logs"]:
                if item["id"] <= self._last_sub_log_id:
                    continue
                self._last_sub_log_id = item["id"]
                if item["level"] == "DATA":
                    raw_msg = str(item["message"])
                    # Strip "#N | " prefix added by PubSubSession._subscriber_loop
                    if " | " in raw_msg:
                        raw_msg = raw_msg.split(" | ", 1)[1]
                    sender = "Tin đến"
                    mine = False
                    body = raw_msg
                    if raw_msg.startswith("[") and "] " in raw_msg:
                        s_part, rest = raw_msg[1:].split("] ", 1)
                        sender = s_part
                        body = rest
                        if s_part == self.name:
                            mine = True
                            sender = f"{self.name} (Bạn)"
                    self._add_ui_msg("msg", body, topic=str(item["topic"]), sender=sender, mine=mine)
                elif item["level"] == "ERROR":
                    self._add_ui_msg("sys", f"Lỗi: {item['message']}")

    def snapshot(self):
        self.touch()
        self._sync_incoming()
        sub_snap = self.sub.snapshot()
        pub_snap = self.pub.snapshot()
        with self.lock:
            return {
                "connected": bool(sub_snap["connected"] and pub_snap["connected"]),
                "name": self.name,
                "host": self.host,
                "port": self.port,
                "topics": sub_snap["topics"],
                "msgs_sent": pub_snap["msgs_sent"],
                "msgs_received": sub_snap["msgs_received"],
                "messages": list(self.messages),
            }


class SessionRegistry:
    MAX_SESSIONS = 60
    IDLE_TTL_SEC = 600.0

    def __init__(self, default_host: str, default_port: int):
        self.default_host = default_host
        self.default_port = default_port
        self._lock = threading.Lock()
        self._sessions: dict[str, SimpleUserSession] = {}
        self._stop = threading.Event()
        threading.Thread(target=self._reaper_loop, daemon=True).start()

    def get(self, sid: str) -> SimpleUserSession:
        sid = (sid or "default").strip()[:64]
        with self._lock:
            sess = self._sessions.get(sid)
            if sess is None:
                if len(self._sessions) >= self.MAX_SESSIONS:
                    # Evict oldest idle session
                    oldest_sid = min(self._sessions, key=lambda k: self._sessions[k].last_seen)
                    old = self._sessions.pop(oldest_sid)
                    old.disconnect()
                sess = SimpleUserSession(sid)
                self._sessions[sid] = sess
            sess.touch()
            return sess

    def _reaper_loop(self):
        while not self._stop.wait(30.0):
            now = time.monotonic()
            expired = []
            with self._lock:
                for sid, sess in list(self._sessions.items()):
                    if now - sess.last_seen > self.IDLE_TTL_SEC:
                        expired.append(self._sessions.pop(sid))
            for sess in expired:
                sess.disconnect()

    def shutdown_all(self):
        self._stop.set()
        with self._lock:
            all_sess = list(self._sessions.values())
            self._sessions.clear()
        for s in all_sess:
            s.disconnect()


def make_simple_handler(reg: SessionRegistry):
    class SimpleHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):  # noqa: A002
            return

        def _send_json(self, obj: dict, status: int = HTTPStatus.OK):
            raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> dict:
            n = int(self.headers.get("Content-Length", "0") or 0)
            if n <= 0:
                return {}
            return json.loads(self.rfile.read(n).decode("utf-8"))

        def do_GET(self):  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path in ("/", "/index.html"):
                html = (
                    SIMPLE_HTML.replace("__DEFAULT_HOST__", reg.default_host)
                    .replace("__DEFAULT_PORT__", str(reg.default_port))
                    .encode("utf-8")
                )
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html)))
                self.end_headers()
                self.wfile.write(html)
                return

            if parsed.path == "/api/state":
                qs = urllib.parse.parse_qs(parsed.query)
                sid = qs.get("sid", ["default"])[0]
                self._send_json(reg.get(sid).snapshot())
                return

            self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

        def do_POST(self):  # noqa: N802
            try:
                body = self._read_json()
            except Exception as exc:
                self._send_json({"ok": False, "message": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return

            sess = reg.get(body.get("sid", "default"))

            if self.path == "/api/connect":
                ok, msg = sess.connect(
                    host=body.get("host", reg.default_host),
                    port=int(body.get("port", reg.default_port)),
                    name=body.get("name", "user"),
                    initial_topic=body.get("topic", ""),
                )
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/disconnect":
                sess.disconnect()
                self._send_json({"ok": True})
                return

            if self.path == "/api/rename":
                ok, msg = sess.rename(body.get("name", ""))
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/subscribe":
                ok, msg = sess.subscribe(body.get("topic", ""))
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/unsubscribe":
                ok, msg = sess.unsubscribe(body.get("topic", ""))
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/publish":
                ok, msg = sess.publish(body.get("topic", ""), body.get("text", ""))
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/ping":
                ok, rtt, msg = sess.pub.ping()
                self._send_json({"ok": ok, "rtt_ms": rtt, "message": msg})
                return

            if self.path == "/api/topics":
                ok, topics, msg = sess.pub.list_topics()
                self._send_json({"ok": ok, "topics": topics, "message": msg})
                return

            self._send_json({"ok": False, "message": "Unknown endpoint"}, status=HTTPStatus.NOT_FOUND)

    return SimpleHandler


def main():
    parser = argparse.ArgumentParser(description="Simple User GUI for IT4062 Pub/Sub Framework")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP bind IP (use 0.0.0.0 on VPS to share via browser)")
    parser.add_argument("--port", type=int, default=8081, help="HTTP port (default 8081)")
    parser.add_argument("--broker-host", default="103.82.193.169", help="Default Pub/Sub Broker IP")
    parser.add_argument("--broker-port", type=int, default=9000, help="Default Pub/Sub Broker Port")
    parser.add_argument("--no-browser", action="store_true", help="Do not auto-open browser")
    args = parser.parse_args()

    reg = SessionRegistry(default_host=args.broker_host, default_port=args.broker_port)
    server = ThreadingHTTPServer((args.host, args.port), make_simple_handler(reg))
    display_host = "127.0.0.1" if args.host == "0.0.0.0" else args.host
    url = f"http://{display_host}:{args.port}/"

    print("===================================================================")
    print("  IT4062 Pub/Sub Simple Client GUI is running")
    print(f"  Listening on: {args.host}:{args.port} -> {url}")
    print(f"  Default Broker: {args.broker_host}:{args.broker_port}")
    print("  Press Ctrl+C to quit.")
    print("===================================================================")

    if not args.no_browser:
        threading.Timer(0.5, lambda: webbrowser.open(url)).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[Simple GUI] Shutting down...")
    finally:
        reg.shutdown_all()
        server.server_close()


if __name__ == "__main__":
    main()
