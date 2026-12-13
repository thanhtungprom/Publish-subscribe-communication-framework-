#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Zero-dependency Web Control Center GUI for IT4062 Project 16 (Pub/Sub Framework).

Features:
- Connects to any Broker (127.0.0.1, Ubuntu VM Bridged IP, or remote VPS IP:Port)
- Side-by-side Fast Subscriber vs Slow Subscriber live visualization & drop detection
- Publisher single-frame & high-speed burst sender with 12-byte Binary Wire Hex Inspector
- Active Topics table (LIST_TOPICS / TOPIC_LIST) & Ping RTT monitor
- Visual Multi-Bot Stress Test / Fan-out Benchmark Runner
- Interactive Malformed Packet & Resilience Test Suite (0xDEAD, 50MB, TCP RST)
- Optional local `./bin/server` launcher & live log console on Linux/macOS/WSL

Run:
    python gui/web_gui.py [--port 8080] [--broker-host 127.0.0.1] [--broker-port 9000] [--no-browser]
"""

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sys
import threading
import time
import webbrowser

GUI_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(GUI_DIR)
if GUI_DIR not in sys.path:
    sys.path.insert(0, GUI_DIR)

from pubsub_core import (  # noqa: E402
    BenchmarkRunner,
    FRAME_HEADER_SIZE,
    LocalBrokerController,
    MSG_CONNECT,
    MSG_PUBLISH,
    PubSubSession,
    pack_frame,
    run_resilience_checks,
)


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>IT4062 Đề tài 16 — Pub/Sub Broker Studio</title>
  <style>
    :root {
      --bg: #0b1120;
      --surface: #111827;
      --surface-2: #1e293b;
      --border: #2d3b52;
      --text: #e2e8f0;
      --muted: #94a3b8;
      --blue: #3b82f6;
      --blue-hover: #2563eb;
      --green: #10b981;
      --amber: #f59e0b;
      --red: #ef4444;
      --cyan: #06b6d4;
      --purple: #8b5cf6;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.45;
    }
    header {
      background: linear-gradient(135deg, #0f172a, #172554);
      border-bottom: 1px solid var(--border);
      padding: 14px 22px;
      display: flex;
      flex-wrap: wrap;
      gap: 14px;
      align-items: center;
      justify-content: space-between;
    }
    .brand h1 {
      margin: 0;
      font-size: 18px;
      font-weight: 700;
      letter-spacing: 0.2px;
      color: #f8fafc;
    }
    .brand p {
      margin: 2px 0 0;
      font-size: 12px;
      color: #93c5fd;
    }
    .conn-bar {
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      align-items: center;
    }
    .conn-bar input, .field input, .field select, .field textarea {
      background: #0f172a;
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 7px;
      padding: 7px 10px;
      font-size: 13px;
      outline: none;
    }
    .conn-bar input:focus, .field input:focus, .field textarea:focus {
      border-color: var(--blue);
    }
    button {
      border: none;
      border-radius: 7px;
      padding: 7px 13px;
      font-size: 13px;
      font-weight: 600;
      cursor: pointer;
      color: #fff;
      background: var(--blue);
      transition: background 0.15s, opacity 0.15s;
    }
    button:hover { background: var(--blue-hover); }
    button:disabled { opacity: 0.45; cursor: not-allowed; }
    .btn-green { background: #059669; }
    .btn-green:hover { background: #047857; }
    .btn-red { background: #dc2626; }
    .btn-red:hover { background: #b91c1c; }
    .btn-amber { background: #d97706; }
    .btn-amber:hover { background: #b45309; }
    .btn-slate { background: #334155; }
    .btn-slate:hover { background: #475569; }
    .btn-purple { background: #7c3aed; }
    .btn-purple:hover { background: #6d28d9; }
    .btn-sm { padding: 5px 9px; font-size: 12px; }

    .tabs {
      display: flex;
      gap: 6px;
      padding: 10px 22px 0;
      background: #0f172a;
      border-bottom: 1px solid var(--border);
      overflow-x: auto;
    }
    .tab-btn {
      background: transparent;
      color: var(--muted);
      border-radius: 8px 8px 0 0;
      padding: 10px 16px;
      border: 1px solid transparent;
      border-bottom: none;
    }
    .tab-btn.active {
      background: var(--bg);
      color: #fff;
      border-color: var(--border);
    }

    main { padding: 18px 22px; max-width: 1560px; margin: 0 auto; }
    .tab-panel { display: none; }
    .tab-panel.active { display: block; }

    .grid-3 {
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 16px;
    }
    .grid-2 {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 16px;
    }
    @media (max-width: 1120px) {
      .grid-3 { grid-template-columns: 1fr; }
      .grid-2 { grid-template-columns: 1fr; }
    }

    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 15px;
      display: flex;
      flex-direction: column;
      gap: 11px;
    }
    .card-hdr {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      border-bottom: 1px solid var(--border);
      padding-bottom: 9px;
    }
    .card-hdr h2 {
      margin: 0;
      font-size: 15px;
      font-weight: 700;
      display: flex;
      align-items: center;
      gap: 8px;
    }
    .badge {
      display: inline-block;
      padding: 3px 9px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 700;
      letter-spacing: 0.2px;
    }
    .b-ok { background: rgba(16, 185, 129, 0.18); color: #34d399; border: 1px solid rgba(16, 185, 129, 0.35); }
    .b-off { background: rgba(148, 163, 184, 0.14); color: #94a3b8; border: 1px solid rgba(148, 163, 184, 0.25); }
    .b-warn { background: rgba(245, 158, 11, 0.18); color: #fbbf24; border: 1px solid rgba(245, 158, 11, 0.35); }
    .b-err { background: rgba(239, 68, 68, 0.18); color: #f87171; border: 1px solid rgba(239, 68, 68, 0.35); }

    .row { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
    .field { display: flex; flex-direction: column; gap: 4px; flex: 1; min-width: 110px; }
    .field label { font-size: 11.5px; color: var(--muted); font-weight: 600; }
    .field input, .field textarea, .field select { width: 100%; }

    .stats-row {
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 8px;
    }
    .stat-box {
      background: #0f172a;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 8px 10px;
    }
    .stat-box .lbl { font-size: 11px; color: var(--muted); }
    .stat-box .val { font-size: 17px; font-weight: 700; margin-top: 2px; color: #f8fafc; }

    .chips { display: flex; flex-wrap: wrap; gap: 6px; min-height: 24px; }
    .chip {
      background: rgba(59, 130, 246, 0.16);
      color: #93c5fd;
      border: 1px solid rgba(59, 130, 246, 0.35);
      border-radius: 999px;
      padding: 2px 9px;
      font-size: 11.5px;
      display: inline-flex;
      align-items: center;
      gap: 6px;
    }
    .chip button {
      background: transparent;
      color: #fca5a5;
      padding: 0 2px;
      font-size: 12px;
    }

    .log-box {
      background: #060b16;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 9px 10px;
      font-family: Consolas, "Cascadia Mono", monospace;
      font-size: 12px;
      height: 250px;
      overflow-y: auto;
      white-space: pre-wrap;
      word-break: break-word;
    }
    .log-line { margin-bottom: 3px; }
    .lvl-DATA { color: #34d399; }
    .lvl-PUB { color: #60a5fa; }
    .lvl-ACK { color: #c084fc; }
    .lvl-INFO { color: #cbd5e1; }
    .lvl-WARN { color: #fbbf24; }
    .lvl-ERROR { color: #f87171; }

    .hex-box {
      background: #060b16;
      border: 1px dashed #3b82f6;
      border-radius: 8px;
      padding: 8px 10px;
      font-family: Consolas, monospace;
      font-size: 11.5px;
      color: #67e8f9;
      word-break: break-all;
    }

    .prog-wrap {
      background: #0f172a;
      border: 1px solid var(--border);
      border-radius: 999px;
      height: 14px;
      overflow: hidden;
    }
    .prog-fill {
      height: 100%;
      width: 0%;
      transition: width 0.2s;
      background: linear-gradient(90deg, #3b82f6, #10b981);
    }

    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td {
      border-bottom: 1px solid var(--border);
      padding: 8px 10px;
      text-align: left;
    }
    th { color: #93c5fd; font-size: 12px; background: #0f172a; }
    .toast {
      position: fixed;
      right: 20px;
      bottom: 20px;
      background: #1e293b;
      color: #f8fafc;
      border: 1px solid var(--blue);
      border-radius: 9px;
      padding: 10px 14px;
      font-size: 13px;
      box-shadow: 0 10px 25px rgba(0, 0, 0, 0.5);
      display: none;
      z-index: 999;
      max-width: 420px;
    }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <h1>IT4062 Đề tài 16 — Publish/Subscribe Control Studio</h1>
      <p>Giao thức nhị phân 12-Byte (Magic 0x5053, v0x01) • Non-blocking epoll Broker • High-Watermark Flow Control</p>
    </div>
    <div class="conn-bar">
      <input id="globalHost" value="__DEFAULT_HOST__" style="width:148px" title="IP Broker (127.0.0.1 / 10.159.84.165 / VPS)" />
      <input id="globalPort" type="number" value="__DEFAULT_PORT__" style="width:82px" title="Cổng TCP Broker" />
      <button class="btn-slate btn-sm" onclick="setHostPreset('127.0.0.1')">Localhost</button>
      <button class="btn-slate btn-sm" onclick="setHostPreset('10.159.84.165')">VM LAN</button>
      <button class="btn-green" onclick="connectAll()">Kết nối tất cả (Demo 3 Client)</button>
      <button class="btn-red btn-sm" onclick="disconnectAll()">Ngắt tất cả</button>
      <button class="btn-purple btn-sm" onclick="pingBroker()">Ping RTT</button>
      <span id="rttBadge" class="badge b-off">RTT: -- ms</span>
    </div>
  </header>

  <nav class="tabs">
    <button class="tab-btn active" onclick="switchTab('tab-demo', this)">1. Pub/Sub &amp; Slow Subscriber Demo</button>
    <button class="tab-btn" onclick="switchTab('tab-topics', this)">2. Quản lý Topic &amp; Broker Logs</button>
    <button class="tab-btn" onclick="switchTab('tab-lab', this)">3. Stress Test (Bots) &amp; Kiểm thử Bảo mật</button>
  </nav>

  <main>
    <!-- TAB 1: WORKSPACE -->
    <section id="tab-demo" class="tab-panel active">
      <!-- So sánh nhanh Fast vs Slow -->
      <div class="card" style="margin-bottom:16px">
        <div class="row" style="justify-content:space-between">
          <div style="font-size:13px;font-weight:700;color:#cbd5e1">
            So sánh trực quan High-Watermark Flow Control (Fast Subscriber 0ms vs Slow Subscriber)
          </div>
          <div id="compareRatioText" style="font-size:12px;color:#93c5fd">
            Chưa có dữ liệu — hãy kết nối và bắn Burst ~700 tin để thấy Server cô lập Slow Subscriber!
          </div>
        </div>
        <div class="grid-2">
          <div>
            <div class="row" style="justify-content:space-between;font-size:12px;margin-bottom:4px">
              <span style="color:#34d399;font-weight:600">Fast Subscriber (0 ms)</span>
              <span id="fastRatioLbl">0 / 0 tin</span>
            </div>
            <div class="prog-wrap"><div id="fastRatioBar" class="prog-fill" style="background:#10b981"></div></div>
          </div>
          <div>
            <div class="row" style="justify-content:space-between;font-size:12px;margin-bottom:4px">
              <span style="color:#fbbf24;font-weight:600">Slow Subscriber (Throttle)</span>
              <span id="slowRatioLbl">0 / 0 tin (Drop phát hiện: 0)</span>
            </div>
            <div class="prog-wrap"><div id="slowRatioBar" class="prog-fill" style="background:#f59e0b"></div></div>
          </div>
        </div>
      </div>

      <div class="grid-3">
        <!-- PUBLISHER -->
        <div class="card">
          <div class="card-hdr">
            <h2>Publisher Console</h2>
            <span id="pubBadge" class="badge b-off">Disconnected</span>
          </div>
          <div class="row">
            <div class="field">
              <label>Client ID</label>
              <input id="pubId" value="pub_studio" />
            </div>
            <button class="btn-green btn-sm" style="margin-top:16px" onclick="connectOne('pub')">Connect</button>
            <button class="btn-red btn-sm" style="margin-top:16px" onclick="disconnectOne('pub')">Disconnect</button>
          </div>
          <div class="row">
            <div class="field">
              <label>Topic gửi tin</label>
              <input id="pubTopic" value="news/tech" />
            </div>
            <button class="btn-slate btn-sm" style="margin-top:16px" onclick="setQuickTopic('news/tech')">news/tech</button>
            <button class="btn-slate btn-sm" style="margin-top:16px" onclick="setQuickTopic('iot/temp')">iot/temp</button>
          </div>
          <div class="field">
            <label>Nội dung Payload (tối đa 1 MB)</label>
            <textarea id="pubMsg" rows="2">Hello from IT4062 Pub/Sub GUI!</textarea>
          </div>
          <div class="row">
            <button style="flex:1" onclick="publishOne()">Gửi 1 bản tin (PUBLISH)</button>
            <button class="btn-slate btn-sm" onclick="previewHex()">Xem Hex 12B</button>
          </div>
          <div style="border-top:1px solid var(--border);padding-top:9px">
            <div style="font-size:12px;font-weight:700;color:#93c5fd;margin-bottom:6px">Bắn tải nhanh Burst (Demo vượt High-Watermark 500 tin)</div>
            <div class="row">
              <div class="field"><label>Số tin</label><input id="burstCount" type="number" value="700" /></div>
              <div class="field"><label>Nghỉ (ms)</label><input id="burstDelay" type="number" value="0" /></div>
              <button class="btn-amber" style="margin-top:16px" onclick="publishBurst()">Bắn Burst</button>
            </div>
          </div>
          <div class="hex-box" id="pubHex">Wire Frame 12B Hex Inspector sẽ hiện tại đây...</div>
          <div class="stats-row">
            <div class="stat-box"><div class="lbl">Đã Publish</div><div class="val" id="pubSent">0</div></div>
            <div class="stat-box" style="grid-column:span 2"><div class="lbl">Server ACK gần nhất</div><div class="val" id="pubAck" style="font-size:12.5px">--</div></div>
          </div>
          <div class="log-box" id="pubLogs" style="height:150px"></div>
        </div>

        <!-- FAST SUBSCRIBER -->
        <div class="card">
          <div class="card-hdr">
            <h2>Fast Subscriber (Realtime 0 ms)</h2>
            <span id="fastBadge" class="badge b-off">Disconnected</span>
          </div>
          <div class="row">
            <div class="field"><label>Client ID</label><input id="fastId" value="fast_sub_gui" /></div>
            <button class="btn-green btn-sm" style="margin-top:16px" onclick="connectOne('fast')">Connect</button>
            <button class="btn-red btn-sm" style="margin-top:16px" onclick="disconnectOne('fast')">Disconnect</button>
          </div>
          <div class="row">
            <div class="field"><label>Đăng ký Topic</label><input id="fastTopic" value="news/tech" /></div>
            <button class="btn-sm" style="margin-top:16px" onclick="subTopic('fast')">Subscribe</button>
          </div>
          <div class="chips" id="fastChips"></div>
          <div class="stats-row">
            <div class="stat-box"><div class="lbl">Tin đã nhận</div><div class="val" id="fastRecv" style="color:#34d399">0</div></div>
            <div class="stat-box"><div class="lbl">Mất mát (Seq)</div><div class="val" id="fastDrops">0</div></div>
            <div class="stat-box"><div class="lbl">Dữ liệu</div><div class="val" id="fastKB">0 KB</div></div>
          </div>
          <div class="log-box" id="fastLogs" style="height:310px"></div>
        </div>

        <!-- SLOW SUBSCRIBER -->
        <div class="card">
          <div class="card-hdr">
            <h2>Slow Subscriber (Nghẽn giả lập)</h2>
            <span id="slowBadge" class="badge b-off">Disconnected</span>
          </div>
          <div class="row">
            <div class="field"><label>Client ID</label><input id="slowId" value="slow_sub_gui" /></div>
            <div class="field" style="max-width:95px"><label>Delay (ms)</label><input id="slowDelay" type="number" value="150" onchange="updateSlowDelay()" /></div>
            <button class="btn-green btn-sm" style="margin-top:16px" onclick="connectOne('slow')">Connect</button>
            <button class="btn-red btn-sm" style="margin-top:16px" onclick="disconnectOne('slow')">Disconnect</button>
          </div>
          <div class="row">
            <div class="field"><label>Đăng ký Topic</label><input id="slowTopic" value="news/tech" /></div>
            <label style="font-size:11.5px;color:#fbbf24;margin-top:16px;display:flex;align-items:center;gap:4px">
              <input type="checkbox" id="slowSmallBuf" checked style="width:auto" /> RCVBUF 4KB
            </label>
            <button class="btn-sm" style="margin-top:16px" onclick="subTopic('slow')">Subscribe</button>
          </div>
          <div class="chips" id="slowChips"></div>
          <div class="stats-row">
            <div class="stat-box"><div class="lbl">Tin đã nhận</div><div class="val" id="slowRecv" style="color:#fbbf24">0</div></div>
            <div class="stat-box"><div class="lbl">Drop phát hiện</div><div class="val" id="slowDrops" style="color:#f87171">0</div></div>
            <div class="stat-box"><div class="lbl">Dữ liệu</div><div class="val" id="slowKB">0 KB</div></div>
          </div>
          <div class="log-box" id="slowLogs" style="height:310px"></div>
        </div>
      </div>
    </section>

    <!-- TAB 2: TOPICS & BROKER LOGS -->
    <section id="tab-topics" class="tab-panel">
      <div class="grid-2">
        <div class="card">
          <div class="card-hdr">
            <h2>Danh sách Topic đang hoạt động (MSG_LIST_TOPICS)</h2>
            <button class="btn-sm" onclick="refreshTopics()">Làm mới danh sách</button>
          </div>
          <table>
            <thead>
              <tr><th>Tên Topic</th><th>Số Subscribers</th><th>Tổng tin đã Publish</th><th>Thao tác nhanh</th></tr>
            </thead>
            <tbody id="topicsTbody">
              <tr><td colspan="4" style="color:var(--muted)">Bấm "Làm mới danh sách" (Publisher cần kết nối trước).</td></tr>
            </tbody>
          </table>
        </div>

        <div class="card">
          <div class="card-hdr">
            <h2>Điều khiển Broker Cục bộ (Linux / Ubuntu / WSL)</h2>
            <span id="localBrokerBadge" class="badge b-off">Kiểm tra...</span>
          </div>
          <div class="row">
            <button class="btn-green" id="btnStartBroker" onclick="localBrokerAction('start')">Khởi động ./bin/server</button>
            <button class="btn-red" id="btnStopBroker" onclick="localBrokerAction('stop')">Dừng Server</button>
          </div>
          <p id="localBrokerHint" style="margin:0;font-size:12px;color:var(--muted)">
            Trên Linux/WSL, có thể bật trực tiếp ./bin/server để xem log [FLOW CONTROL] ngay tại đây. Trên Windows, chạy server trên Ubuntu VM / VPS rồi nhập IP ở thanh trên cùng.
          </p>
          <div class="log-box" id="brokerLogs" style="height:320px"></div>
        </div>
      </div>
    </section>

    <!-- TAB 3: BENCHMARK & RESILIENCE LAB -->
    <section id="tab-lab" class="tab-panel">
      <div class="grid-2">
        <div class="card">
          <div class="card-hdr">
            <h2>Kiểm thử Chịu tải Fan-out (Multi-Bot Stress Benchmark)</h2>
            <span id="benchBadge" class="badge b-off">Sẵn sàng</span>
          </div>
          <div class="row">
            <button class="btn-slate btn-sm" onclick="applyBenchPreset(30, 5, 100, 0)">Preset Nhẹ (15k Fan-out)</button>
            <button class="btn-slate btn-sm" onclick="applyBenchPreset(100, 20, 100, 0)">Preset Trung bình (200k Fan-out)</button>
            <button class="btn-slate btn-sm" onclick="applyBenchPreset(200, 45, 200, 0)">Preset Nặng (1.8M Fan-out)</button>
          </div>
          <div class="grid-2" style="gap:10px">
            <div class="field"><label>Topic Benchmark</label><input id="bTopic" value="load/gui" /></div>
            <div class="field"><label>Payload Size (Bytes)</label><input id="bSize" type="number" value="64" /></div>
            <div class="field"><label>Số Subscriber Bots</label><input id="bSubs" type="number" value="30" /></div>
            <div class="field"><label>Số Publisher Bots</label><input id="bPubs" type="number" value="5" /></div>
            <div class="field"><label>Số tin / Publisher</label><input id="bMsgs" type="number" value="100" /></div>
            <div class="field"><label>Delay mỗi tin Pub (ms)</label><input id="bDelay" type="number" value="0" /></div>
          </div>
          <div class="row">
            <button class="btn-green" onclick="startBench()">Chạy Stress Test</button>
            <button class="btn-red" onclick="stopBench()">Dừng khẩn cấp</button>
            <span id="benchPhase" style="font-size:12.5px;color:#93c5fd">Sẵn sàng</span>
          </div>
          <div class="prog-wrap"><div id="benchBar" class="prog-fill"></div></div>
          <div class="stats-row">
            <div class="stat-box"><div class="lbl">Đã Publish</div><div class="val" id="bPubDone">0 / 0</div></div>
            <div class="stat-box"><div class="lbl">Fan-out Nhận được</div><div class="val" id="bDelivDone" style="color:#34d399">0 / 0</div></div>
            <div class="stat-box"><div class="lbl">Thông lượng</div><div class="val" id="bRate">0 /s</div></div>
          </div>
          <div class="stats-row">
            <div class="stat-box"><div class="lbl">Băng thông ứng dụng</div><div class="val" id="bBw">0 MB/s</div></div>
            <div class="stat-box"><div class="lbl">Tỷ lệ nhận</div><div class="val" id="bPct">0%</div></div>
            <div class="stat-box"><div class="lbl">Lỗi / Ngắt kết nối</div><div class="val" id="bErr">0</div></div>
          </div>
          <div id="benchSummary" style="font-size:12.5px;color:#cbd5e1;min-height:20px"></div>
        </div>

        <div class="card">
          <div class="card-hdr">
            <h2>Kiểm thử Chống Gói tin Lỗi &amp; Phục hồi (Resilience Suite)</h2>
            <button class="btn-amber btn-sm" onclick="runResilience()">Chạy 4 Kịch bản Tấn công</button>
          </div>
          <p style="margin:0;font-size:12.5px;color:var(--muted)">
            Mô phỏng trực tiếp từ bộ kiểm thử <code>tests/test_malformed.py</code>: gửi Magic sai (0xDEAD), Header khai báo khống 50 MB, ngắt TCP RST đột ngột giữa luồng và xác minh Broker không crash.
          </p>
          <table>
            <thead><tr><th>Kịch bản</th><th>Kết quả</th><th>Chi tiết phản hồi từ Server</th></tr></thead>
            <tbody id="resilienceTbody">
              <tr><td colspan="3" style="color:var(--muted)">Bấm "Chạy 4 Kịch bản Tấn công" để kiểm chứng ngay trên Server.</td></tr>
            </tbody>
          </table>
        </div>
      </div>
    </section>
  </main>

  <div id="toast" class="toast"></div>

  <script>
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
      el.style.borderColor = isErr ? "#ef4444" : "#3b82f6";
      el.style.display = "block";
      clearTimeout(window._toastTimer);
      window._toastTimer = setTimeout(() => { el.style.display = "none"; }, 3500);
    }

    function switchTab(id, btn) {
      document.querySelectorAll(".tab-panel").forEach(p => p.classList.remove("active"));
      document.querySelectorAll(".tab-btn").forEach(b => b.classList.remove("active"));
      document.getElementById(id).classList.add("active");
      btn.classList.add("active");
    }

    function hostPort() {
      return {
        host: document.getElementById("globalHost").value.trim() || "127.0.0.1",
        port: parseInt(document.getElementById("globalPort").value, 10) || 9000,
      };
    }

    function setHostPreset(ip) {
      document.getElementById("globalHost").value = ip;
      showToast("Đã đặt Server Host = " + ip);
    }

    function setQuickTopic(t) {
      document.getElementById("pubTopic").value = t;
      document.getElementById("fastTopic").value = t;
      document.getElementById("slowTopic").value = t;
    }

    async function postJson(url, data) {
      const res = await fetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(data || {}),
      });
      return res.json();
    }

    async function connectOne(role) {
      const hp = hostPort();
      const body = { role, host: hp.host, port: hp.port };
      if (role === "pub") body.client_id = document.getElementById("pubId").value;
      if (role === "fast") {
        body.client_id = document.getElementById("fastId").value;
        body.topic = document.getElementById("fastTopic").value;
        body.delay_ms = 0;
        body.rcvbuf_bytes = 0;
      }
      if (role === "slow") {
        body.client_id = document.getElementById("slowId").value;
        body.topic = document.getElementById("slowTopic").value;
        body.delay_ms = parseInt(document.getElementById("slowDelay").value, 10) || 0;
        body.rcvbuf_bytes = document.getElementById("slowSmallBuf").checked ? 4096 : 0;
      }
      const r = await postJson("/api/connect", body);
      showToast(r.message || (r.ok ? "OK" : "Lỗi"), !r.ok);
      pollState();
    }

    async function disconnectOne(role) {
      const r = await postJson("/api/disconnect", { role });
      showToast(r.message || "Đã ngắt kết nối");
      pollState();
    }

    async function connectAll() {
      const hp = hostPort();
      const r = await postJson("/api/connect_all", {
        host: hp.host,
        port: hp.port,
        pub_id: document.getElementById("pubId").value,
        fast_id: document.getElementById("fastId").value,
        slow_id: document.getElementById("slowId").value,
        topic: document.getElementById("pubTopic").value,
        slow_delay_ms: parseInt(document.getElementById("slowDelay").value, 10) || 150,
        slow_rcvbuf: document.getElementById("slowSmallBuf").checked ? 4096 : 0,
      });
      showToast(r.message, !r.ok);
      pollState();
    }

    async function disconnectAll() {
      await postJson("/api/disconnect_all", {});
      showToast("Đã ngắt toàn bộ phiên Demo.");
      pollState();
    }

    async function subTopic(role) {
      const topic = document.getElementById(role === "fast" ? "fastTopic" : "slowTopic").value;
      const r = await postJson("/api/subscribe", { role, topic });
      showToast(r.message, !r.ok);
      pollState();
    }

    async function unsubTopic(role, topic) {
      const r = await postJson("/api/unsubscribe", { role, topic });
      showToast(r.message, !r.ok);
      pollState();
    }

    async function updateSlowDelay() {
      const delay_ms = parseInt(document.getElementById("slowDelay").value, 10) || 0;
      await postJson("/api/set_delay", { role: "slow", delay_ms });
    }

    async function publishOne() {
      const topic = document.getElementById("pubTopic").value;
      const payload = document.getElementById("pubMsg").value;
      const r = await postJson("/api/publish", { topic, payload });
      if (r.hex) document.getElementById("pubHex").textContent = r.hex;
      showToast(r.ok ? "Đã gửi thành công: " + r.message : r.message, !r.ok);
      pollState();
    }

    async function previewHex() {
      const topic = document.getElementById("pubTopic").value;
      const payload = document.getElementById("pubMsg").value;
      const r = await postJson("/api/preview_hex", { topic, payload });
      if (r.hex) document.getElementById("pubHex").textContent = r.hex;
    }

    async function publishBurst() {
      const topic = document.getElementById("pubTopic").value;
      const count = parseInt(document.getElementById("burstCount").value, 10) || 700;
      const delay_ms = parseInt(document.getElementById("burstDelay").value, 10) || 0;
      const r = await postJson("/api/publish_burst", { topic, count, delay_ms });
      showToast(r.message, !r.ok);
      pollState();
    }

    async function pingBroker() {
      const r = await postJson("/api/ping", {});
      const badge = document.getElementById("rttBadge");
      if (r.ok) {
        badge.className = "badge b-ok";
        badge.textContent = "RTT: " + r.rtt_ms.toFixed(2) + " ms";
        showToast("PONG (" + r.rtt_ms.toFixed(2) + " ms)");
      } else {
        badge.className = "badge b-err";
        badge.textContent = "Ping Fail";
        showToast(r.message || "Chưa kết nối Publisher", true);
      }
    }

    async function refreshTopics() {
      const r = await postJson("/api/topics", {});
      const tbody = document.getElementById("topicsTbody");
      if (!r.ok) {
        showToast(r.message || "Không lấy được danh sách Topic", true);
        return;
      }
      if (!r.topics || r.topics.length === 0) {
        tbody.innerHTML = '<tr><td colspan="4" style="color:var(--muted)">Chưa có Topic nào đang hoạt động trên Server.</td></tr>';
        return;
      }
      tbody.innerHTML = r.topics.map(t =>
        '<tr>' +
        '<td><code>' + esc(t.topic) + '</code></td>' +
        '<td>' + esc(t.subscribers) + '</td>' +
        '<td>' + esc(t.published) + '</td>' +
        '<td><button class="btn-sm" onclick="setQuickTopic(\'' + esc(t.topic).replace(/'/g, "") + '\')">Chọn Topic</button></td>' +
        '</tr>'
      ).join("");
    }

    async function localBrokerAction(action) {
      const hp = hostPort();
      const r = await postJson("/api/local_broker", { action, port: hp.port });
      showToast(r.message, !r.ok);
      pollState();
    }

    function applyBenchPreset(subs, pubs, msgs, delay) {
      document.getElementById("bSubs").value = subs;
      document.getElementById("bPubs").value = pubs;
      document.getElementById("bMsgs").value = msgs;
      document.getElementById("bDelay").value = delay;
    }

    async function startBench() {
      const hp = hostPort();
      const r = await postJson("/api/bench/start", {
        host: hp.host,
        port: hp.port,
        topic: document.getElementById("bTopic").value,
        subs: parseInt(document.getElementById("bSubs").value, 10) || 20,
        pubs: parseInt(document.getElementById("bPubs").value, 10) || 5,
        msgs_per_pub: parseInt(document.getElementById("bMsgs").value, 10) || 100,
        pub_delay_ms: parseInt(document.getElementById("bDelay").value, 10) || 0,
        payload_size: parseInt(document.getElementById("bSize").value, 10) || 64,
      });
      showToast(r.message, !r.ok);
      pollState();
    }

    async function stopBench() {
      await postJson("/api/bench/stop", {});
      showToast("Đang dừng Benchmark...");
    }

    async function runResilience() {
      const hp = hostPort();
      const tbody = document.getElementById("resilienceTbody");
      tbody.innerHTML = '<tr><td colspan="3" style="color:#93c5fd">Đang chạy 4 kịch bản tấn công lên ' + esc(hp.host) + ':' + hp.port + '...</td></tr>';
      const r = await postJson("/api/resilience", hp);
      tbody.innerHTML = (r.results || []).map(item =>
        '<tr>' +
        '<td>' + esc(item.name) + '</td>' +
        '<td><span class="badge ' + (item.passed ? 'b-ok' : 'b-err') + '">' + (item.passed ? 'PASSED' : 'FAILED') + '</span></td>' +
        '<td>' + esc(item.detail) + '</td>' +
        '</tr>'
      ).join("");
    }

    function renderLogs(elId, logs) {
      const el = document.getElementById(elId);
      const atBottom = (el.scrollHeight - el.scrollTop - el.clientHeight) < 40;
      el.innerHTML = (logs || []).slice(-120).map(l =>
        '<div class="log-line lvl-' + esc(l.level) + '">[' + esc(l.time) + '] ' +
        (l.topic ? '[' + esc(l.topic) + '] ' : '') + esc(l.message) + '</div>'
      ).join("");
      if (atBottom) el.scrollTop = el.scrollHeight;
    }

    function renderChips(elId, role, topics) {
      const el = document.getElementById(elId);
      if (!topics || topics.length === 0) {
        el.innerHTML = '<span style="font-size:11.5px;color:var(--muted)">Chưa đăng ký topic nào.</span>';
        return;
      }
      el.innerHTML = topics.map(t =>
        '<span class="chip">' + esc(t) + ' <button title="Unsubscribe" onclick="unsubTopic(\'' + role + '\', \'' + esc(t).replace(/'/g, "") + '\')">&times;</button></span>'
      ).join("");
    }

    async function pollState() {
      try {
        const res = await fetch("/api/state");
        const st = await res.json();

        // Publisher
        const pub = st.pub;
        document.getElementById("pubBadge").className = "badge " + (pub.connected ? "b-ok" : "b-off");
        document.getElementById("pubBadge").textContent = pub.connected ? ("Connected (" + pub.client_id + ")") : "Disconnected";
        document.getElementById("pubSent").textContent = pub.msgs_sent;
        document.getElementById("pubAck").textContent = pub.last_ack || "--";
        if (pub.last_hex_frame) document.getElementById("pubHex").textContent = pub.last_hex_frame;
        renderLogs("pubLogs", pub.logs);

        // Fast Sub
        const fast = st.fast;
        document.getElementById("fastBadge").className = "badge " + (fast.connected ? "b-ok" : "b-off");
        document.getElementById("fastBadge").textContent = fast.connected ? ("Connected (" + fast.client_id + ")") : "Disconnected";
        document.getElementById("fastRecv").textContent = fast.msgs_received;
        document.getElementById("fastDrops").textContent = fast.estimated_drops;
        document.getElementById("fastKB").textContent = (fast.bytes_received / 1024).toFixed(1) + " KB";
        renderChips("fastChips", "fast", fast.topics);
        renderLogs("fastLogs", fast.logs);

        // Slow Sub
        const slow = st.slow;
        document.getElementById("slowBadge").className = "badge " + (slow.connected ? "b-warn" : "b-off");
        document.getElementById("slowBadge").textContent = slow.connected ? ("Connected (" + slow.delay_ms + "ms)") : "Disconnected";
        document.getElementById("slowRecv").textContent = slow.msgs_received;
        document.getElementById("slowDrops").textContent = slow.estimated_drops;
        document.getElementById("slowKB").textContent = (slow.bytes_received / 1024).toFixed(1) + " KB";
        renderChips("slowChips", "slow", slow.topics);
        renderLogs("slowLogs", slow.logs);

        // Comparison bars
        const base = Math.max(pub.msgs_sent, fast.msgs_received, 1);
        const fastPct = Math.min(100, (fast.msgs_received / base) * 100);
        const slowPct = Math.min(100, (slow.msgs_received / base) * 100);
        document.getElementById("fastRatioBar").style.width = (pub.msgs_sent > 0 || fast.msgs_received > 0 ? fastPct : 0) + "%";
        document.getElementById("slowRatioBar").style.width = (pub.msgs_sent > 0 || slow.msgs_received > 0 ? slowPct : 0) + "%";
        document.getElementById("fastRatioLbl").textContent = fast.msgs_received + " / " + pub.msgs_sent + " tin (" + fastPct.toFixed(1) + "%)";
        document.getElementById("slowRatioLbl").textContent = slow.msgs_received + " / " + pub.msgs_sent + " tin (Drop phát hiện: " + slow.estimated_drops + ")";
        if (pub.msgs_sent > 0) {
          document.getElementById("compareRatioText").textContent =
            "Fast nhận " + fastPct.toFixed(1) + "% — Slow nhận " + slowPct.toFixed(1) + "% (Broker bảo vệ RAM không bị treo Fast Sub!)";
        }

        // Local broker
        const lb = st.local_broker;
        const lbBadge = document.getElementById("localBrokerBadge");
        if (!lb.supported) {
          lbBadge.className = "badge b-off";
          lbBadge.textContent = "Remote Mode (Windows / Không có ./bin/server)";
          document.getElementById("btnStartBroker").disabled = true;
          document.getElementById("btnStopBroker").disabled = true;
        } else if (lb.running) {
          lbBadge.className = "badge b-ok";
          lbBadge.textContent = "Server Running";
          document.getElementById("btnStartBroker").disabled = true;
          document.getElementById("btnStopBroker").disabled = false;
        } else {
          lbBadge.className = "badge b-off";
          lbBadge.textContent = "Stopped";
          document.getElementById("btnStartBroker").disabled = false;
          document.getElementById("btnStopBroker").disabled = true;
        }
        const bl = document.getElementById("brokerLogs");
        bl.textContent = (lb.logs || []).join("\n");

        // Benchmark
        const bm = st.benchmark;
        document.getElementById("benchBadge").className = "badge " + (bm.running ? "b-warn" : "b-ok");
        document.getElementById("benchBadge").textContent = bm.running ? "Running..." : bm.phase;
        document.getElementById("benchPhase").textContent = bm.phase + " (" + bm.elapsed_sec + "s)";
        document.getElementById("bPubDone").textContent = bm.published + " / " + bm.expected_publishes;
        document.getElementById("bDelivDone").textContent = bm.delivered + " / " + bm.expected_deliveries;
        document.getElementById("bRate").textContent = bm.deliv_rate + " /s";
        document.getElementById("bBw").textContent = bm.bandwidth_mb_s + " MB/s";
        document.getElementById("bPct").textContent = bm.delivery_pct + "%";
        document.getElementById("bErr").textContent = bm.errors;
        document.getElementById("benchBar").style.width = Math.min(100, bm.delivery_pct) + "%";
        document.getElementById("benchSummary").textContent = bm.summary || "";
      } catch (e) {
        // Ignore transient poll glitches
      }
    }

    setInterval(pollState, 400);
    pollState();
  </script>
</body>
</html>
"""


class AppContext:
    def __init__(self, default_host: str = "127.0.0.1", default_port: int = 9000):
        self.default_host = default_host
        self.default_port = default_port
        self.pub = PubSubSession("pub", is_subscriber=False)
        self.fast = PubSubSession("fast", is_subscriber=True)
        self.slow = PubSubSession("slow", is_subscriber=True)
        self.benchmark = BenchmarkRunner()
        self.local_broker = LocalBrokerController(PROJECT_ROOT)
        self._burst_lock = threading.Lock()
        self._burst_running = False

    def session_for(self, role: str) -> PubSubSession:
        if role == "fast":
            return self.fast
        if role == "slow":
            return self.slow
        return self.pub

    def start_burst(self, topic: str, count: int, delay_ms: int) -> tuple[bool, str]:
        if not self.pub.connected:
            return False, "Publisher chưa kết nối Broker."
        with self._burst_lock:
            if self._burst_running:
                return False, "Một đợt bắn Burst đang chạy."
            self._burst_running = True

        count = max(1, min(10000, int(count)))
        delay_ms = max(0, min(5000, int(delay_ms)))

        def worker():
            try:
                for i in range(1, count + 1):
                    if not self.pub.connected:
                        break
                    msg = f"Burst [seq={i}] ts={int(time.time())} - IT4062 SlowSubscriber Check"
                    ok, _, _ = self.pub.publish(topic, msg)
                    if not ok:
                        break
                    if delay_ms > 0:
                        time.sleep(delay_ms / 1000.0)
            finally:
                with self._burst_lock:
                    self._burst_running = False

        threading.Thread(target=worker, daemon=True).start()
        return True, f"Đang bắn {count} tin (seq 1..{count}) lên topic '{topic}'!"


def make_handler(ctx: AppContext):
    class DashboardHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):  # noqa: A002
            return

        def _send_json(self, obj: dict, status: int = HTTPStatus.OK) -> None:
            raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length", "0") or 0)
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8"))

        def do_GET(self):  # noqa: N802
            if self.path in ("/", "/index.html"):
                html = (
                    HTML_PAGE.replace("__DEFAULT_HOST__", ctx.default_host)
                    .replace("__DEFAULT_PORT__", str(ctx.default_port))
                    .encode("utf-8")
                )
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html)))
                self.end_headers()
                self.wfile.write(html)
                return

            if self.path == "/api/state":
                self._send_json({
                    "pub": ctx.pub.snapshot(),
                    "fast": ctx.fast.snapshot(),
                    "slow": ctx.slow.snapshot(),
                    "benchmark": ctx.benchmark.snapshot(),
                    "local_broker": ctx.local_broker.snapshot(),
                })
                return

            self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

        def do_POST(self):  # noqa: N802
            try:
                body = self._read_json()
            except Exception as exc:
                self._send_json({"ok": False, "message": f"Invalid JSON: {exc}"}, status=HTTPStatus.BAD_REQUEST)
                return

            if self.path == "/api/connect":
                role = body.get("role", "pub")
                sess = ctx.session_for(role)
                ok, msg = sess.connect(
                    host=body.get("host", ctx.default_host),
                    port=int(body.get("port", ctx.default_port)),
                    client_id=body.get("client_id", f"{role}_gui"),
                    delay_ms=int(body.get("delay_ms", 0)),
                    rcvbuf_bytes=int(body.get("rcvbuf_bytes", 0)),
                )
                if ok and role in ("fast", "slow") and body.get("topic"):
                    sess.subscribe(body["topic"])
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/disconnect":
                sess = ctx.session_for(body.get("role", "pub"))
                sess.disconnect()
                self._send_json({"ok": True, "message": f"Đã ngắt {sess.role_name}."})
                return

            if self.path == "/api/connect_all":
                host = body.get("host", ctx.default_host)
                port = int(body.get("port", ctx.default_port))
                topic = (body.get("topic") or "news/tech").strip()
                ok1, m1 = ctx.pub.connect(host, port, body.get("pub_id", "pub_studio"))
                ok2, m2 = ctx.fast.connect(host, port, body.get("fast_id", "fast_sub_gui"), delay_ms=0)
                ok3, m3 = ctx.slow.connect(
                    host,
                    port,
                    body.get("slow_id", "slow_sub_gui"),
                    delay_ms=int(body.get("slow_delay_ms", 150)),
                    rcvbuf_bytes=int(body.get("slow_rcvbuf", 4096)),
                )
                if ok2 and topic:
                    ctx.fast.subscribe(topic)
                if ok3 and topic:
                    ctx.slow.subscribe(topic)
                ok = ok1 and ok2 and ok3
                msg = (
                    f"Đã kết nối đủ 3 Client tới {host}:{port} và theo dõi '{topic}'!"
                    if ok
                    else f"Kết nối lỗi: pub=({m1}), fast=({m2}), slow=({m3})"
                )
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/disconnect_all":
                ctx.pub.disconnect()
                ctx.fast.disconnect()
                ctx.slow.disconnect()
                self._send_json({"ok": True, "message": "Đã ngắt tất cả kết nối."})
                return

            if self.path == "/api/subscribe":
                sess = ctx.session_for(body.get("role", "fast"))
                ok, msg = sess.subscribe(body.get("topic", ""))
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/unsubscribe":
                sess = ctx.session_for(body.get("role", "fast"))
                ok, msg = sess.unsubscribe(body.get("topic", ""))
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/set_delay":
                ctx.slow.set_delay_ms(int(body.get("delay_ms", 0)))
                self._send_json({"ok": True})
                return

            if self.path == "/api/preview_hex":
                try:
                    raw = pack_frame(MSG_PUBLISH, body.get("topic", ""), body.get("payload", ""))
                    hdr_hex = " ".join(f"{b:02X}" for b in raw[:FRAME_HEADER_SIZE])
                    full_hex = " ".join(f"{b:02X}" for b in raw[:96])
                    self._send_json({"ok": True, "hex": f"Header(12B): [{hdr_hex}] | Wire({len(raw)}B): {full_hex}"})
                except Exception as exc:
                    self._send_json({"ok": False, "message": str(exc)})
                return

            if self.path == "/api/publish":
                ok, msg, raw = ctx.pub.publish(body.get("topic", ""), body.get("payload", ""))
                hex_txt = ""
                if raw:
                    hdr_hex = " ".join(f"{b:02X}" for b in raw[:FRAME_HEADER_SIZE])
                    full_hex = " ".join(f"{b:02X}" for b in raw[:80])
                    hex_txt = f"Header(12B): [{hdr_hex}] | Sent({len(raw)}B): {full_hex}"
                self._send_json({"ok": ok, "message": msg, "hex": hex_txt})
                return

            if self.path == "/api/publish_burst":
                ok, msg = ctx.start_burst(
                    body.get("topic", "news/tech"),
                    int(body.get("count", 700)),
                    int(body.get("delay_ms", 0)),
                )
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/ping":
                ok, rtt, msg = ctx.pub.ping()
                self._send_json({"ok": ok, "rtt_ms": rtt, "message": msg})
                return

            if self.path == "/api/topics":
                ok, items, raw_text = ctx.pub.list_topics()
                self._send_json({"ok": ok, "topics": items, "message": raw_text})
                return

            if self.path == "/api/local_broker":
                action = body.get("action")
                if action == "start":
                    ok, msg = ctx.local_broker.start(port=int(body.get("port", ctx.default_port)))
                else:
                    ok, msg = ctx.local_broker.stop()
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/bench/start":
                ok, msg = ctx.benchmark.start(
                    host=body.get("host", ctx.default_host),
                    port=int(body.get("port", ctx.default_port)),
                    topic=body.get("topic", "load/gui"),
                    subs=int(body.get("subs", 20)),
                    pubs=int(body.get("pubs", 5)),
                    msgs_per_pub=int(body.get("msgs_per_pub", 100)),
                    pub_delay_ms=int(body.get("pub_delay_ms", 0)),
                    payload_size=int(body.get("payload_size", 64)),
                )
                self._send_json({"ok": ok, "message": msg})
                return

            if self.path == "/api/bench/stop":
                ctx.benchmark.stop()
                self._send_json({"ok": True, "message": "Đã gửi lệnh dừng Benchmark."})
                return

            if self.path == "/api/resilience":
                results = run_resilience_checks(
                    body.get("host", ctx.default_host),
                    int(body.get("port", ctx.default_port)),
                )
                self._send_json({"ok": True, "results": results})
                return

            self._send_json({"ok": False, "message": "Unknown endpoint"}, status=HTTPStatus.NOT_FOUND)

    return DashboardHandler


def main():
    parser = argparse.ArgumentParser(description="IT4062 Pub/Sub Web Dashboard GUI")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP bind address for GUI (default 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port for GUI (default 8080)")
    parser.add_argument("--broker-host", default="127.0.0.1", help="Default Broker IP")
    parser.add_argument("--broker-port", type=int, default=9000, help="Default Broker TCP Port")
    parser.add_argument("--no-browser", action="store_true", help="Do not auto-open browser")
    args = parser.parse_args()

    ctx = AppContext(default_host=args.broker_host, default_port=args.broker_port)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(ctx))
    url = f"http://{args.host}:{args.port}/"
    print("===================================================================")
    print("  IT4062 Pub/Sub Web Control Studio is running")
    print(f"  Open in browser: {url}")
    print("  Press Ctrl+C to quit.")
    print("===================================================================")

    if not args.no_browser:
        threading.Timer(0.5, lambda: webbrowser.open(url)).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[GUI] Shutting down Web Control Studio...")
    finally:
        ctx.pub.disconnect()
        ctx.fast.disconnect()
        ctx.slow.disconnect()
        ctx.benchmark.stop()
        ctx.local_broker.stop()
        server.server_close()


if __name__ == "__main__":
    main()
