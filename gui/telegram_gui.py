#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Telegram-Style Messenger GUI for IT4062 Project 16 (Publish/Subscribe Framework).

Features:
- Authentic Telegram Web layout (2-column channel list + chat canvas, paper-plane branding)
- Light Mode (classic Telegram green/sky wallpaper) & Night Mode (Telegram Dark) toggle
- Zero external dependencies (Python standard library + gui/pubsub_core.py)
- Multi-user session isolation per browser tab (sessionStorage)
- Live Rename without disconnecting (MSG_CONNECT update in-place)
- Auto-discovered Server Topics ("Khám phá" tab) + Unread badges per topic
- Reply-to message quote blocks (100% compatible with plain text clients)
- Built-in Emoji picker, in-chat message search, Ping RTT monitor, subtle notification chime
- Mobile-responsive layout (works seamlessly on phones & laptops)

Usage:
  Local: python gui/telegram_gui.py --broker-host 103.82.193.169 --port 8082
  VPS:   python3 gui/telegram_gui.py --host 0.0.0.0 --port 8081 --broker-host 127.0.0.1 --broker-port 9000 --no-browser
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


TELEGRAM_HTML = r"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no" />
  <title>TelePubSub — IT4062 Đề tài 16</title>
  <style>
    :root {
      --tg-blue: #3390ec;
      --tg-blue-hover: #287fd6;
      --tg-blue-soft: rgba(51, 144, 236, 0.12);
      --tg-bg: #ffffff;
      --tg-sidebar-bg: #ffffff;
      --tg-hover: #f4f4f5;
      --tg-active: #3390ec;
      --tg-active-text: #ffffff;
      --tg-border: #dfe1e5;
      --tg-text: #111827;
      --tg-muted: #707579;
      --tg-input-bg: #f4f4f5;
      --tg-bubble-in: #ffffff;
      --tg-bubble-out: #eeffde;
      --tg-bubble-out-meta: #4fae4e;
      --tg-bubble-shadow: 0 1px 2px rgba(16, 35, 47, 0.14);
      --tg-sys-bg: rgba(20, 40, 28, 0.32);
      --tg-sys-text: #ffffff;
      --tg-chat-bg: #c8dec0;
      --tg-chat-grad: radial-gradient(circle at 18% 20%, #d8ebb8 0%, #b5d6b2 45%, #94c5b3 100%);
      --tg-danger: #e53935;
      --tg-green: #4fae4e;
      --tg-reply-bg: rgba(51, 144, 236, 0.10);
      --tg-reply-bar: #3390ec;
      --tg-reply-out-bg: rgba(79, 174, 78, 0.14);
      --tg-reply-out-bar: #4fae4e;
      --tg-modal-bg: #ffffff;
      --tg-drawer-bg: #ffffff;
    }

    body.dark {
      --tg-blue: #5288c1;
      --tg-blue-hover: #649bd4;
      --tg-blue-soft: rgba(82, 136, 193, 0.18);
      --tg-bg: #0e1621;
      --tg-sidebar-bg: #17212b;
      --tg-hover: #202b36;
      --tg-active: #2b5278;
      --tg-active-text: #ffffff;
      --tg-border: #101921;
      --tg-text: #f5f5f5;
      --tg-muted: #7f91a4;
      --tg-input-bg: #242f3d;
      --tg-bubble-in: #182533;
      --tg-bubble-out: #2b5278;
      --tg-bubble-out-meta: #7eb5e6;
      --tg-bubble-shadow: 0 1px 2px rgba(0, 0, 0, 0.35);
      --tg-sys-bg: rgba(24, 37, 51, 0.72);
      --tg-sys-text: #e2e8f0;
      --tg-chat-bg: #0e1621;
      --tg-chat-grad: radial-gradient(circle at 20% 25%, #122030 0%, #0e1621 55%, #0b121b 100%);
      --tg-danger: #ef5350;
      --tg-green: #66bb6a;
      --tg-reply-bg: rgba(100, 181, 246, 0.12);
      --tg-reply-bar: #64b5f6;
      --tg-reply-out-bg: rgba(255, 255, 255, 0.10);
      --tg-reply-out-bar: #90caf9;
      --tg-modal-bg: #17212b;
      --tg-drawer-bg: #17212b;
    }

    * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
    html, body {
      margin: 0;
      padding: 0;
      height: 100%;
      width: 100%;
      overflow: hidden;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
      background: var(--tg-bg);
      color: var(--tg-text);
    }

    /* Custom slim Telegram scrollbars */
    ::-webkit-scrollbar { width: 6px; height: 6px; }
    ::-webkit-scrollbar-track { background: transparent; }
    ::-webkit-scrollbar-thumb { background: rgba(112, 117, 121, 0.32); border-radius: 99px; }
    ::-webkit-scrollbar-thumb:hover { background: rgba(112, 117, 121, 0.55); }

    /* Main 2-column Telegram shell */
    .app {
      display: flex;
      height: 100vh;
      width: 100vw;
      overflow: hidden;
      position: relative;
    }

    /* ==================== LEFT SIDEBAR ==================== */
    .sidebar {
      width: 356px;
      min-width: 300px;
      max-width: 420px;
      background: var(--tg-sidebar-bg);
      border-right: 1px solid var(--tg-border);
      display: flex;
      flex-direction: column;
      position: relative;
      z-index: 10;
      flex-shrink: 0;
    }

    .sb-top {
      display: flex;
      align-items: center;
      gap: 10px;
      padding: 10px 14px 8px;
    }

    .icon-btn {
      width: 40px;
      height: 40px;
      border-radius: 50%;
      border: none;
      background: transparent;
      color: var(--tg-muted);
      cursor: pointer;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
      transition: background 0.15s, color 0.15s;
    }
    .icon-btn:hover { background: var(--tg-hover); color: var(--tg-text); }
    .icon-btn.danger:hover { background: rgba(229, 57, 53, 0.12); color: var(--tg-danger); }

    .search-wrap {
      flex: 1;
      position: relative;
      display: flex;
      align-items: center;
    }
    .search-wrap svg {
      position: absolute;
      left: 13px;
      color: var(--tg-muted);
      pointer-events: none;
    }
    .search-input {
      width: 100%;
      height: 40px;
      border-radius: 22px;
      border: 1.5px solid transparent;
      background: var(--tg-input-bg);
      color: var(--tg-text);
      padding: 0 14px 0 38px;
      font-size: 14px;
      outline: none;
      transition: border-color 0.15s, background 0.15s;
    }
    .search-input:focus {
      border-color: var(--tg-blue);
      background: var(--tg-sidebar-bg);
    }
    .search-input::placeholder { color: var(--tg-muted); }

    /* Folder Tabs (Telegram Web style) */
    .sb-tabs {
      display: flex;
      border-bottom: 1px solid var(--tg-border);
      padding: 0 10px;
      gap: 4px;
    }
    .sb-tab {
      flex: 1;
      background: transparent;
      border: none;
      padding: 10px 8px;
      font-size: 13.5px;
      font-weight: 600;
      color: var(--tg-muted);
      cursor: pointer;
      position: relative;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 6px;
      border-radius: 8px 8px 0 0;
      transition: background 0.15s, color 0.15s;
    }
    .sb-tab:hover { background: var(--tg-hover); color: var(--tg-text); }
    .sb-tab.active { color: var(--tg-blue); }
    .sb-tab.active::after {
      content: "";
      position: absolute;
      left: 16%;
      right: 16%;
      bottom: 0;
      height: 3px;
      background: var(--tg-blue);
      border-radius: 3px 3px 0 0;
    }
    .tab-pill {
      font-size: 11px;
      font-weight: 700;
      padding: 1px 6px;
      border-radius: 99px;
      background: var(--tg-input-bg);
      color: var(--tg-muted);
    }
    .sb-tab.active .tab-pill {
      background: var(--tg-blue);
      color: #fff;
    }

    /* Channel list */
    .chat-list {
      flex: 1;
      overflow-y: auto;
      padding: 6px 8px 80px;
    }

    .chat-row {
      display: flex;
      align-items: center;
      gap: 12px;
      padding: 9px 10px;
      border-radius: 12px;
      cursor: pointer;
      user-select: none;
      transition: background 0.12s;
      margin-bottom: 2px;
    }
    .chat-row:hover { background: var(--tg-hover); }
    .chat-row.active {
      background: var(--tg-active);
      color: var(--tg-active-text);
    }

    .avatar {
      width: 50px;
      height: 50px;
      border-radius: 50%;
      color: #fff;
      font-weight: 700;
      font-size: 17px;
      display: flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
      letter-spacing: 0.3px;
      text-transform: uppercase;
      user-select: none;
    }
    .avatar.sm { width: 40px; height: 40px; font-size: 15px; }
    .avatar.xs { width: 32px; height: 32px; font-size: 12px; }
    .avatar.lg { width: 56px; height: 56px; font-size: 20px; }

    .chat-row-body { flex: 1; min-width: 0; }
    .chat-row-top {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-bottom: 3px;
    }
    .chat-name {
      font-size: 15px;
      font-weight: 600;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
      display: flex;
      align-items: center;
      gap: 5px;
    }
    .chat-time {
      font-size: 12px;
      color: var(--tg-muted);
      flex-shrink: 0;
    }
    .chat-row.active .chat-time { color: rgba(255, 255, 255, 0.82); }

    .chat-row-bottom {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
    }
    .chat-preview {
      font-size: 13.5px;
      color: var(--tg-muted);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
      flex: 1;
    }
    .chat-row.active .chat-preview { color: rgba(255, 255, 255, 0.86); }
    .chat-preview strong { font-weight: 600; color: var(--tg-text); }
    .chat-row.active .chat-preview strong { color: #fff; }

    .unread-badge {
      min-width: 22px;
      height: 22px;
      padding: 0 6px;
      border-radius: 11px;
      background: var(--tg-blue);
      color: #fff;
      font-size: 12px;
      font-weight: 700;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
    }
    .chat-row.active .unread-badge {
      background: #fff;
      color: var(--tg-blue);
    }

    .join-chip {
      padding: 5px 12px;
      border-radius: 16px;
      border: none;
      background: var(--tg-blue-soft);
      color: var(--tg-blue);
      font-size: 12.5px;
      font-weight: 600;
      cursor: pointer;
      flex-shrink: 0;
      transition: background 0.15s, color 0.15s;
    }
    .join-chip:hover { background: var(--tg-blue); color: #fff; }
    .join-chip.joined {
      background: rgba(79, 174, 78, 0.14);
      color: var(--tg-green);
    }

    .sb-empty {
      text-align: center;
      padding: 36px 18px;
      color: var(--tg-muted);
      font-size: 13.5px;
      line-height: 1.5;
    }

    /* Floating Action Button (FAB) */
    .fab {
      position: absolute;
      right: 18px;
      bottom: 20px;
      width: 54px;
      height: 54px;
      border-radius: 50%;
      border: none;
      background: var(--tg-blue);
      color: #fff;
      cursor: pointer;
      display: flex;
      align-items: center;
      justify-content: center;
      box-shadow: 0 4px 14px rgba(51, 144, 236, 0.42);
      transition: transform 0.15s, background 0.15s;
      z-index: 15;
    }
    .fab:hover { background: var(--tg-blue-hover); transform: scale(1.06); }
    .fab:active { transform: scale(0.96); }

    /* ==================== RIGHT CHAT STAGE ==================== */
    .chat-stage {
      flex: 1;
      min-width: 0;
      display: flex;
      flex-direction: column;
      position: relative;
      background: var(--tg-chat-bg);
      background-image: var(--tg-chat-grad);
    }

    /* Subtle Telegram SVG doodle overlay */
    .chat-stage::before {
      content: "";
      position: absolute;
      inset: 0;
      pointer-events: none;
      opacity: 0.11;
      background-image: url("data:image/svg+xml,%3Csvg width='120' height='120' viewBox='0 0 120 120' xmlns='http://www.w3.org/2000/svg'%3E%3Cg fill='none' stroke='%231b4332' stroke-width='1.5' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M16 24l18-7-7 18-3-8-8-3z'/%3E%3Ccircle cx='78' cy='26' r='7'/%3E%3Cpath d='M92 64c4 0 7 3 7 7s-3 7-7 7h-9l-5 4v-4c-3-1-5-4-5-7 0-4 3-7 7-7h12z'/%3E%3Cpath d='M22 86l5-10 5 10h-10z'/%3E%3Cpath d='M56 54l3 6 7 1-5 5 1 7-6-3-6 3 1-7-5-5 7-1 3-6z'/%3E%3Ccircle cx='52' cy='98' r='4'/%3E%3C/g%3E%3C/svg%3E");
      background-size: 120px 120px;
    }
    body.dark .chat-stage::before {
      opacity: 0.06;
      filter: invert(1);
    }

    .chat-header {
      height: 58px;
      padding: 0 16px;
      background: var(--tg-sidebar-bg);
      border-bottom: 1px solid var(--tg-border);
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      position: relative;
      z-index: 5;
      flex-shrink: 0;
    }
    .chat-hdr-left {
      display: flex;
      align-items: center;
      gap: 12px;
      min-width: 0;
      cursor: pointer;
    }
    .mobile-back { display: none; }
    .chat-hdr-info { min-width: 0; }
    .chat-hdr-title {
      font-size: 15.5px;
      font-weight: 700;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .chat-hdr-sub {
      font-size: 12.5px;
      color: var(--tg-muted);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .chat-hdr-sub.online { color: var(--tg-blue); }

    .chat-hdr-actions {
      display: flex;
      align-items: center;
      gap: 4px;
      flex-shrink: 0;
    }
    .rtt-chip {
      font-size: 12px;
      font-weight: 600;
      padding: 4px 10px;
      border-radius: 99px;
      background: var(--tg-blue-soft);
      color: var(--tg-blue);
      border: none;
      cursor: pointer;
      display: inline-flex;
      align-items: center;
      gap: 5px;
    }
    .rtt-chip:hover { filter: brightness(0.95); }
    .dot-live {
      width: 7px;
      height: 7px;
      border-radius: 50%;
      background: var(--tg-green);
      display: inline-block;
    }
    .dot-live.off { background: var(--tg-danger); }

    /* In-chat search bar */
    .inchat-search {
      display: none;
      padding: 8px 16px;
      background: var(--tg-sidebar-bg);
      border-bottom: 1px solid var(--tg-border);
      align-items: center;
      gap: 10px;
      z-index: 5;
    }
    .inchat-search.open { display: flex; }

    /* Message Feed */
    .messages-wrap {
      flex: 1;
      overflow-y: auto;
      padding: 16px 14px 14px;
      position: relative;
      z-index: 2;
      display: flex;
      flex-direction: column;
    }
    .messages-inner {
      width: 100%;
      max-width: 780px;
      margin: auto auto 0;
      display: flex;
      flex-direction: column;
      gap: 6px;
    }

    .stage-empty {
      margin: auto;
      background: var(--tg-sys-bg);
      color: var(--tg-sys-text);
      padding: 14px 22px;
      border-radius: 18px;
      font-size: 14px;
      text-align: center;
      max-width: 360px;
      line-height: 1.5;
      backdrop-filter: blur(6px);
    }

    .sys-pill {
      align-self: center;
      background: var(--tg-sys-bg);
      color: var(--tg-sys-text);
      padding: 4px 13px;
      border-radius: 99px;
      font-size: 12.5px;
      font-weight: 500;
      margin: 6px 0;
      text-align: center;
      max-width: 88%;
      backdrop-filter: blur(4px);
    }

    /* Message row with avatar */
    .msg-row {
      display: flex;
      align-items: flex-end;
      gap: 8px;
      max-width: 82%;
      position: relative;
    }
    .msg-row.in { align-self: flex-start; }
    .msg-row.out { align-self: flex-end; flex-direction: row-reverse; }

    .msg-avatar-slot {
      width: 32px;
      flex-shrink: 0;
    }

    .bubble {
      position: relative;
      padding: 7px 11px 6px 12px;
      border-radius: 15px;
      box-shadow: var(--tg-bubble-shadow);
      min-width: 88px;
      word-break: break-word;
      transition: transform 0.1s;
    }
    .msg-row.in .bubble {
      background: var(--tg-bubble-in);
      border-bottom-left-radius: 5px;
    }
    .msg-row.out .bubble {
      background: var(--tg-bubble-out);
      border-bottom-right-radius: 5px;
    }

    .bubble-sender {
      font-size: 13px;
      font-weight: 700;
      margin-bottom: 2px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
    }

    .bubble-quote {
      border-left: 3px solid var(--tg-reply-bar);
      background: var(--tg-reply-bg);
      border-radius: 6px;
      padding: 4px 8px;
      margin: 3px 0 5px;
      font-size: 12.5px;
    }
    .msg-row.out .bubble-quote {
      border-left-color: var(--tg-reply-out-bar);
      background: var(--tg-reply-out-bg);
    }
    .bubble-quote-who {
      font-weight: 700;
      color: var(--tg-blue);
      font-size: 12px;
    }
    .msg-row.out .bubble-quote-who { color: var(--tg-bubble-out-meta); }
    .bubble-quote-text {
      color: var(--tg-muted);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
      max-width: 340px;
    }

    .bubble-text {
      font-size: 14.5px;
      line-height: 1.42;
      white-space: pre-wrap;
    }
    .bubble-text a { color: var(--tg-blue); text-decoration: underline; }
    body.dark .msg-row.out .bubble-text a { color: #90caf9; }

    .bubble-meta {
      display: inline-flex;
      align-items: center;
      gap: 3px;
      float: right;
      margin: 4px 0 -2px 10px;
      font-size: 11px;
      color: var(--tg-muted);
      user-select: none;
    }
    .msg-row.out .bubble-meta { color: var(--tg-bubble-out-meta); }

    .reply-hover-btn {
      opacity: 0;
      border: none;
      background: rgba(0, 0, 0, 0.28);
      color: #fff;
      width: 28px;
      height: 28px;
      border-radius: 50%;
      cursor: pointer;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
      align-self: center;
      transition: opacity 0.14s, background 0.14s;
    }
    .msg-row:hover .reply-hover-btn { opacity: 1; }
    .reply-hover-btn:hover { background: var(--tg-blue); }

    /* ==================== COMPOSER ==================== */
    .composer-outer {
      padding: 8px 14px 14px;
      position: relative;
      z-index: 6;
      flex-shrink: 0;
    }
    .composer-wrap {
      max-width: 780px;
      margin: 0 auto;
      display: flex;
      align-items: flex-end;
      gap: 10px;
      position: relative;
    }
    .composer-box {
      flex: 1;
      background: var(--tg-sidebar-bg);
      border-radius: 22px;
      box-shadow: 0 2px 10px rgba(0, 0, 0, 0.12);
      display: flex;
      flex-direction: column;
      overflow: hidden;
    }

    .reply-bar {
      display: none;
      align-items: center;
      gap: 10px;
      padding: 8px 14px 4px;
      border-bottom: 1px solid var(--tg-border);
    }
    .reply-bar.show { display: flex; }
    .reply-bar-line {
      width: 3px;
      height: 30px;
      border-radius: 3px;
      background: var(--tg-blue);
      flex-shrink: 0;
    }
    .reply-bar-body { flex: 1; min-width: 0; }
    .reply-bar-who { font-size: 12.5px; font-weight: 700; color: var(--tg-blue); }
    .reply-bar-txt {
      font-size: 12.5px;
      color: var(--tg-muted);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }

    .composer-row {
      display: flex;
      align-items: flex-end;
      gap: 4px;
      padding: 6px 10px 6px 8px;
    }
    .composer-input {
      flex: 1;
      border: none;
      background: transparent;
      color: var(--tg-text);
      font-family: inherit;
      font-size: 15px;
      line-height: 1.4;
      padding: 8px 6px;
      max-height: 130px;
      resize: none;
      outline: none;
    }
    .composer-input::placeholder { color: var(--tg-muted); }

    .send-btn {
      width: 48px;
      height: 48px;
      border-radius: 50%;
      border: none;
      background: var(--tg-blue);
      color: #fff;
      cursor: pointer;
      display: flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
      box-shadow: 0 2px 10px rgba(51, 144, 236, 0.36);
      transition: transform 0.14s, background 0.14s;
    }
    .send-btn:hover { background: var(--tg-blue-hover); transform: scale(1.04); }
    .send-btn:active { transform: scale(0.95); }
    .send-btn:disabled { opacity: 0.45; cursor: not-allowed; transform: none; }

    /* Emoji Popover */
    .emoji-pop {
      display: none;
      position: absolute;
      left: 0;
      bottom: 60px;
      width: 310px;
      background: var(--tg-modal-bg);
      border: 1px solid var(--tg-border);
      border-radius: 16px;
      padding: 10px;
      box-shadow: 0 12px 32px rgba(0, 0, 0, 0.22);
      z-index: 30;
    }
    .emoji-pop.open { display: block; }
    .emoji-grid {
      display: grid;
      grid-template-columns: repeat(8, 1fr);
      gap: 4px;
    }
    .emoji-btn {
      border: none;
      background: transparent;
      font-size: 21px;
      padding: 5px 0;
      border-radius: 8px;
      cursor: pointer;
    }
    .emoji-btn:hover { background: var(--tg-hover); }

    /* ==================== DRAWER (HAMBURGER MENU) ==================== */
    .backdrop {
      display: none;
      position: fixed;
      inset: 0;
      background: rgba(0, 0, 0, 0.42);
      z-index: 40;
    }
    .backdrop.open { display: block; }

    .drawer {
      position: fixed;
      top: 0;
      left: 0;
      bottom: 0;
      width: 300px;
      max-width: 86vw;
      background: var(--tg-drawer-bg);
      z-index: 50;
      transform: translateX(-105%);
      transition: transform 0.22s cubic-bezier(0.2, 0.8, 0.2, 1);
      display: flex;
      flex-direction: column;
      box-shadow: 8px 0 28px rgba(0, 0, 0, 0.22);
    }
    .drawer.open { transform: translateX(0); }

    .drawer-hdr {
      padding: 20px 18px 16px;
      background: linear-gradient(135deg, #3390ec, #2575c7);
      color: #fff;
    }
    body.dark .drawer-hdr {
      background: linear-gradient(135deg, #223549, #17212b);
      border-bottom: 1px solid var(--tg-border);
    }
    .drawer-name { font-size: 16.5px; font-weight: 700; margin-top: 12px; }
    .drawer-sub { font-size: 12.5px; opacity: 0.86; margin-top: 2px; }

    .drawer-body {
      flex: 1;
      overflow-y: auto;
      padding: 10px 8px;
    }
    .drawer-section {
      padding: 10px 12px;
      border-bottom: 1px solid var(--tg-border);
      margin-bottom: 6px;
    }
    .drawer-label {
      font-size: 11.5px;
      font-weight: 700;
      color: var(--tg-blue);
      text-transform: uppercase;
      letter-spacing: 0.4px;
      margin-bottom: 8px;
    }
    .inline-form { display: flex; gap: 6px; }
    .tg-input {
      width: 100%;
      padding: 9px 12px;
      border-radius: 10px;
      border: 1.5px solid var(--tg-border);
      background: var(--tg-input-bg);
      color: var(--tg-text);
      font-size: 14px;
      outline: none;
    }
    .tg-input:focus { border-color: var(--tg-blue); background: var(--tg-modal-bg); }

    .tg-btn {
      border: none;
      border-radius: 10px;
      padding: 9px 14px;
      background: var(--tg-blue);
      color: #fff;
      font-size: 13.5px;
      font-weight: 600;
      cursor: pointer;
      white-space: nowrap;
      transition: background 0.15s;
    }
    .tg-btn:hover { background: var(--tg-blue-hover); }
    .tg-btn.secondary {
      background: var(--tg-input-bg);
      color: var(--tg-text);
    }
    .tg-btn.secondary:hover { background: var(--tg-hover); }
    .tg-btn.danger { background: var(--tg-danger); }

    .drawer-item {
      width: 100%;
      border: none;
      background: transparent;
      color: var(--tg-text);
      padding: 11px 14px;
      border-radius: 10px;
      font-size: 14.5px;
      font-weight: 500;
      cursor: pointer;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      text-align: left;
    }
    .drawer-item:hover { background: var(--tg-hover); }
    .drawer-item-left { display: flex; align-items: center; gap: 13px; }
    .drawer-item.danger { color: var(--tg-danger); }

    /* Switch toggle */
    .switch {
      width: 38px;
      height: 22px;
      border-radius: 99px;
      background: #b0b7be;
      position: relative;
      transition: background 0.2s;
      flex-shrink: 0;
    }
    .switch::after {
      content: "";
      position: absolute;
      top: 3px;
      left: 3px;
      width: 16px;
      height: 16px;
      border-radius: 50%;
      background: #fff;
      transition: transform 0.2s;
    }
    .switch.on { background: var(--tg-blue); }
    .switch.on::after { transform: translateX(16px); }

    /* ==================== MODALS (LOGIN + NEW TOPIC) ==================== */
    .modal-wrap {
      display: none;
      position: fixed;
      inset: 0;
      background: rgba(0, 0, 0, 0.52);
      backdrop-filter: blur(4px);
      z-index: 60;
      align-items: center;
      justify-content: center;
      padding: 16px;
    }
    .modal-wrap.open { display: flex; }

    .modal-card {
      width: 100%;
      max-width: 400px;
      background: var(--tg-modal-bg);
      border-radius: 18px;
      padding: 26px 24px 22px;
      box-shadow: 0 18px 48px rgba(0, 0, 0, 0.32);
      animation: popIn 0.18s ease-out;
    }
    @keyframes popIn {
      from { opacity: 0; transform: scale(0.94); }
      to { opacity: 1; transform: scale(1); }
    }

    .tg-logo-circle {
      width: 76px;
      height: 76px;
      border-radius: 50%;
      background: linear-gradient(135deg, #37aee2, #1e96c8);
      color: #fff;
      display: flex;
      align-items: center;
      justify-content: center;
      margin: 0 auto 14px;
      box-shadow: 0 8px 22px rgba(51, 144, 236, 0.34);
    }
    .modal-title {
      margin: 0 0 6px;
      font-size: 20px;
      font-weight: 700;
      text-align: center;
    }
    .modal-sub {
      margin: 0 0 18px;
      font-size: 13.5px;
      color: var(--tg-muted);
      text-align: center;
      line-height: 1.45;
    }
    .field { margin-bottom: 12px; }
    .field label {
      display: block;
      font-size: 12px;
      font-weight: 600;
      color: var(--tg-muted);
      margin-bottom: 4px;
    }
    .row-2 { display: grid; grid-template-columns: 2fr 1fr; gap: 8px; }
    .modal-actions {
      display: flex;
      gap: 8px;
      justify-content: flex-end;
      margin-top: 16px;
    }

    details.adv {
      margin-top: 6px;
      border: 1px solid var(--tg-border);
      border-radius: 10px;
      padding: 8px 10px;
    }
    details.adv summary {
      cursor: pointer;
      font-size: 12.5px;
      font-weight: 600;
      color: var(--tg-muted);
      user-select: none;
    }

    /* Toast */
    .toast {
      position: fixed;
      top: 16px;
      left: 50%;
      transform: translateX(-50%);
      background: rgba(17, 24, 39, 0.92);
      color: #fff;
      padding: 9px 18px;
      border-radius: 99px;
      font-size: 13.5px;
      font-weight: 500;
      display: none;
      z-index: 99;
      box-shadow: 0 8px 24px rgba(0, 0, 0, 0.28);
    }

    /* ==================== RESPONSIVE MOBILE ==================== */
    @media (max-width: 760px) {
      .sidebar {
        width: 100%;
        max-width: 100%;
        position: absolute;
        inset: 0;
        transition: transform 0.2s ease;
      }
      .chat-stage {
        width: 100%;
        position: absolute;
        inset: 0;
        transform: translateX(100%);
        transition: transform 0.2s ease;
      }
      .app.mobile-chat .sidebar { transform: translateX(-30%); }
      .app.mobile-chat .chat-stage { transform: translateX(0); }
      .mobile-back { display: inline-flex; }
      .msg-row { max-width: 90%; }
    }
  </style>
</head>
<body>
  <div class="app" id="appRoot">
    <!-- ==================== LEFT SIDEBAR ==================== -->
    <aside class="sidebar">
      <div class="sb-top">
        <button class="icon-btn" onclick="openDrawer()" title="Menu & Cài đặt">
          <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round">
            <line x1="3" y1="6" x2="21" y2="6"/><line x1="3" y1="12" x2="21" y2="12"/><line x1="3" y1="18" x2="21" y2="18"/>
          </svg>
        </button>
        <div class="search-wrap">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round">
            <circle cx="11" cy="11" r="7"/><line x1="21" y1="21" x2="16.65" y2="16.65"/>
          </svg>
          <input class="search-input" id="sbSearch" placeholder="Tìm kiếm kênh..." oninput="renderSidebar()" />
        </div>
      </div>

      <div class="sb-tabs">
        <button class="sb-tab active" id="tabJoined" onclick="switchSbTab('joined')">
          Kênh của tôi <span class="tab-pill" id="cntJoined">0</span>
        </button>
        <button class="sb-tab" id="tabDiscover" onclick="switchSbTab('discover')">
          Khám phá <span class="tab-pill" id="cntDiscover">0</span>
        </button>
      </div>

      <div class="chat-list" id="chatList"></div>

      <button class="fab" onclick="openNewTopicModal()" title="Tạo hoặc tham gia kênh mới">
        <svg width="23" height="23" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
          <path d="M12 20h9"/><path d="M16.5 3.5a2.121 2.121 0 0 1 3 3L7 19l-4 1 1-4L16.5 3.5z"/>
        </svg>
      </button>
    </aside>

    <!-- ==================== RIGHT CHAT STAGE ==================== -->
    <main class="chat-stage">
      <div class="chat-header">
        <div class="chat-hdr-left" onclick="toggleMobileChat(false)">
          <button class="icon-btn mobile-back" title="Quay lại danh sách">
            <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round">
              <polyline points="15 18 9 12 15 6"/>
            </svg>
          </button>
          <div class="avatar sm" id="hdrAvatar" style="background:linear-gradient(135deg,#37aee2,#1e96c8)">PS</div>
          <div class="chat-hdr-info">
            <div class="chat-hdr-title" id="hdrTitle">TelePubSub</div>
            <div class="chat-hdr-sub" id="hdrSub">Chọn một chủ đề để bắt đầu trò chuyện</div>
          </div>
        </div>

        <div class="chat-hdr-actions">
          <button class="rtt-chip" id="btnPingHdr" onclick="doPing()" title="Kiểm tra độ trễ tới Broker">
            <span class="dot-live off" id="dotLive"></span>
            <span id="rttText">Chưa kết nối</span>
          </button>
          <button class="icon-btn" onclick="toggleInChatSearch()" title="Tìm tin nhắn trong kênh">
            <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round">
              <circle cx="11" cy="11" r="7"/><line x1="21" y1="21" x2="16.65" y2="16.65"/>
            </svg>
          </button>
          <button class="icon-btn danger" id="btnLeaveTopic" onclick="leaveActiveTopic()" title="Rời chủ đề này" style="display:none">
            <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round">
              <path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"/><polyline points="16 17 21 12 16 7"/><line x1="21" y1="12" x2="9" y2="12"/>
            </svg>
          </button>
        </div>
      </div>

      <div class="inchat-search" id="inChatSearchBar">
        <input class="tg-input" id="inChatQuery" placeholder="Lọc tin nhắn trong kênh này..." oninput="renderMessages(true)" />
        <button class="tg-btn secondary" onclick="toggleInChatSearch(false)">Đóng</button>
      </div>

      <div class="messages-wrap" id="msgWrap">
        <div class="messages-inner" id="msgInner">
          <div class="stage-empty">
            Chào mừng đến với <b>TelePubSub</b>.<br/>
            Kết nối vào Broker C (epoll) và chọn một kênh bên trái để nhắn tin thời gian thực!
          </div>
        </div>
      </div>

      <div class="composer-outer">
        <div class="composer-wrap">
          <div class="emoji-pop" id="emojiPop">
            <div class="emoji-grid" id="emojiGrid"></div>
          </div>

          <div class="composer-box">
            <div class="reply-bar" id="replyBar">
              <div class="reply-bar-line"></div>
              <div class="reply-bar-body">
                <div class="reply-bar-who" id="replyWho">Trả lời</div>
                <div class="reply-bar-txt" id="replyTxt"></div>
              </div>
              <button class="icon-btn" style="width:30px;height:30px" onclick="cancelReply()" title="Hủy trả lời">✕</button>
            </div>
            <div class="composer-row">
              <button class="icon-btn" onclick="toggleEmoji()" title="Biểu tượng cảm xúc" style="width:38px;height:38px">
                <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round">
                  <circle cx="12" cy="12" r="10"/><path d="M8 14s1.5 2 4 2 4-2 4-2"/><line x1="9" y1="9" x2="9.01" y2="9"/><line x1="15" y1="9" x2="15.01" y2="9"/>
                </svg>
              </button>
              <textarea class="composer-input" id="msgInput" rows="1" placeholder="Nhắn tin... (Enter gửi, Shift+Enter xuống dòng)" onkeydown="handleComposerKey(event)" oninput="autoGrow(this)"></textarea>
            </div>
          </div>

          <button class="send-btn" id="btnSend" onclick="sendMessage()" title="Gửi tin nhắn (PUBLISH)">
            <svg width="22" height="22" viewBox="0 0 24 24" fill="currentColor" style="transform:translateX(1px)">
              <path d="M2.01 21L23 12 2.01 3 2 10l15 2-15 2z"/>
            </svg>
          </button>
        </div>
      </div>
    </main>
  </div>

  <!-- ==================== HAMBURGER DRAWER ==================== -->
  <div class="backdrop" id="drawerBackdrop" onclick="closeDrawer()"></div>
  <aside class="drawer" id="drawer">
    <div class="drawer-hdr">
      <div class="avatar lg" id="drawerAvatar" style="background:rgba(255,255,255,0.22)">U</div>
      <div class="drawer-name" id="drawerName">Chưa kết nối</div>
      <div class="drawer-sub" id="drawerSub">IT4062 Pub/Sub Broker</div>
    </div>
    <div class="drawer-body">
      <div class="drawer-section">
        <div class="drawer-label">Đổi tên hiển thị (không ngắt kết nối)</div>
        <div class="inline-form">
          <input class="tg-input" id="renameInput" placeholder="Nhập tên mới..." onkeydown="if(event.key==='Enter') doRename()" />
          <button class="tg-btn" onclick="doRename()">Lưu</button>
        </div>
      </div>

      <button class="drawer-item" onclick="closeDrawer(); openNewTopicModal();">
        <span class="drawer-item-left">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><circle cx="12" cy="12" r="10"/><line x1="12" y1="8" x2="12" y2="16"/><line x1="8" y1="12" x2="16" y2="12"/></svg>
          Tạo / Tham gia kênh mới
        </span>
      </button>

      <button class="drawer-item" onclick="toggleDarkMode()">
        <span class="drawer-item-left">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/></svg>
          Chế độ ban đêm
        </span>
        <span class="switch" id="darkSwitch"></span>
      </button>

      <button class="drawer-item" onclick="toggleSound()">
        <span class="drawer-item-left">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"/><path d="M19.07 4.93a10 10 0 0 1 0 14.14"/></svg>
          Âm báo tin nhắn đến
        </span>
        <span class="switch on" id="soundSwitch"></span>
      </button>

      <button class="drawer-item" onclick="closeDrawer(); refreshServerTopics(true);">
        <span class="drawer-item-left">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><polyline points="23 4 23 10 17 10"/><path d="M20.49 15a9 9 0 1 1-2.12-9.36L23 10"/></svg>
          Làm mới danh sách kênh Server
        </span>
      </button>

      <button class="drawer-item" onclick="closeDrawer(); openLoginModal();">
        <span class="drawer-item-left">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><rect x="2" y="2" width="20" height="8" rx="2"/><rect x="2" y="14" width="20" height="8" rx="2"/><line x1="6" y1="6" x2="6.01" y2="6"/><line x1="6" y1="18" x2="6.01" y2="18"/></svg>
          Cấu hình máy chủ Broker
        </span>
      </button>

      <button class="drawer-item danger" id="drawerDisconnectBtn" onclick="doDisconnect()">
        <span class="drawer-item-left">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"/><polyline points="16 17 21 12 16 7"/><line x1="21" y1="12" x2="9" y2="12"/></svg>
          Ngắt kết nối
        </span>
      </button>
    </div>
  </aside>

  <!-- ==================== LOGIN / CONNECT MODAL ==================== -->
  <div class="modal-wrap open" id="loginModal">
    <div class="modal-card">
      <div class="tg-logo-circle">
        <svg width="38" height="38" viewBox="0 0 24 24" fill="currentColor" style="transform:translateX(-1px)">
          <path d="M2.01 21L23 12 2.01 3 2 10l15 2-15 2z"/>
        </svg>
      </div>
      <h2 class="modal-title">TelePubSub</h2>
      <p class="modal-sub">Nhắn tin thời gian thực qua giao thức nhị phân 12-Byte &amp; C epoll Broker (IT4062 Đề tài 16).</p>

      <div class="field">
        <label>Tên hiển thị của bạn</label>
        <input class="tg-input" id="loginName" placeholder="VD: patdz, Minh, An..." onkeydown="if(event.key==='Enter') doConnect()" />
      </div>
      <div class="field">
        <label>Kênh / Chủ đề đầu tiên muốn vào</label>
        <input class="tg-input" id="loginTopic" value="chat/chung" placeholder="chat/chung" onkeydown="if(event.key==='Enter') doConnect()" />
      </div>

      <details class="adv">
        <summary>Cài đặt máy chủ Broker (__DEFAULT_HOST__:__DEFAULT_PORT__)</summary>
        <div class="row-2" style="margin-top:10px">
          <div class="field" style="margin-bottom:0">
            <label>Địa chỉ IP Server</label>
            <input class="tg-input" id="loginHost" value="__DEFAULT_HOST__" />
          </div>
          <div class="field" style="margin-bottom:0">
            <label>Cổng</label>
            <input class="tg-input" id="loginPort" type="number" value="__DEFAULT_PORT__" />
          </div>
        </div>
      </details>

      <div class="modal-actions">
        <button class="tg-btn secondary" id="btnCancelLogin" style="display:none" onclick="closeLoginModal()">Đóng</button>
        <button class="tg-btn" style="flex:1;padding:11px" id="btnConnectSubmit" onclick="doConnect()">Bắt đầu trò chuyện</button>
      </div>
    </div>
  </div>

  <!-- ==================== NEW TOPIC MODAL ==================== -->
  <div class="modal-wrap" id="topicModal">
    <div class="modal-card" style="max-width:370px">
      <h2 class="modal-title" style="text-align:left;font-size:18px">Tạo hoặc tham gia kênh</h2>
      <p class="modal-sub" style="text-align:left;margin-bottom:14px">
        Nhập tên chủ đề mới để tự động tạo kênh, hoặc nhập tên kênh đã có để tham gia chung phòng.
      </p>
      <div class="field">
        <label>Tên kênh / Chủ đề (phân biệt hoa-thường)</label>
        <input class="tg-input" id="newTopicInput" placeholder="VD: nhom16, bongda/cr7, thongbao..." onkeydown="if(event.key==='Enter') createOrJoinTopic()" />
      </div>
      <div class="modal-actions">
        <button class="tg-btn secondary" onclick="closeNewTopicModal()">Hủy</button>
        <button class="tg-btn" onclick="createOrJoinTopic()">Tham gia ngay</button>
      </div>
    </div>
  </div>

  <div class="toast" id="toast"></div>

  <script>
    const TAB_SID = (() => {
      let s = sessionStorage.getItem('telepubsub_sid');
      if (!s) {
        s = 'tg_' + Math.random().toString(36).slice(2, 10);
        sessionStorage.setItem('telepubsub_sid', s);
      }
      return s;
    })();

    const AVATAR_GRADIENTS = [
      'linear-gradient(135deg, #ff885e, #ff516a)',
      'linear-gradient(135deg, #ffcd6a, #ffa85c)',
      'linear-gradient(135deg, #82b1ff, #665fff)',
      'linear-gradient(135deg, #a0de7e, #54cb68)',
      'linear-gradient(135deg, #53edd6, #28c9b7)',
      'linear-gradient(135deg, #72d5fd, #2a9ef1)',
      'linear-gradient(135deg, #e0a2f3, #d669ed)',
    ];
    const NAME_COLORS_LIGHT = ['#cc444b', '#d97706', '#7c3aed', '#15803d', '#0f766e', '#1d4ed8', '#be185d'];
    const NAME_COLORS_DARK  = ['#ff8a80', '#ffd180', '#b388ff', '#69f0ae', '#64ffda', '#82b1ff', '#ff80ab'];
    const EMOJIS = [
      '😀','😂','🤣','😊','😍','🥰','😎','🤩','🤔','😮','😭','😤','😡','🤯','🥳','😴',
      '👍','👎','👏','🙏','🤝','🔥','❤️','💔','💯','✨','🎉','🚀','⚡','⚽','🐐','🏆',
      '👀','💀','🤡','👻','🤖','💻','📡','🛡️'
    ];

    let state = { connected: false, name: '', host: '__DEFAULT_HOST__', port: __DEFAULT_PORT__, topics: [], messages: [] };
    let serverTopics = [];
    let sbTab = 'joined';
    let activeTopic = '';
    let unreadCounts = {};
    let lastSeenMsgId = 0;
    let lastRenderedSig = '';
    let replyTarget = null;
    let soundEnabled = localStorage.getItem('telepubsub_sound') !== '0';
    let pollInFlight = false;
    let topicsTick = 0;

    function hashStr(str) {
      let h = 0;
      const s = String(str || '');
      for (let i = 0; i < s.length; i++) h = ((h << 5) - h + s.charCodeAt(i)) | 0;
      return Math.abs(h);
    }
    function avatarBg(str) { return AVATAR_GRADIENTS[hashStr(str) % AVATAR_GRADIENTS.length]; }
    function senderColor(str) {
      const dark = document.body.classList.contains('dark');
      const arr = dark ? NAME_COLORS_DARK : NAME_COLORS_LIGHT;
      return arr[hashStr(str) % arr.length];
    }
    function initials(str) {
      const clean = String(str || '?').replace(/^#/, '').trim();
      if (!clean) return '?';
      const parts = clean.split(/[\s\/_-]+/).filter(Boolean);
      if (parts.length >= 2) return (parts[0][0] + parts[1][0]).toUpperCase();
      return clean.slice(0, 2).toUpperCase();
    }
    function esc(s) {
      return String(s == null ? '' : s)
        .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
    }
    function linkify(text) {
      const safe = esc(text);
      return safe.replace(/(https?:\/\/[^\s<]+)/g, '<a href="$1" target="_blank" rel="noopener noreferrer">$1</a>');
    }

    function toast(msg) {
      const el = document.getElementById('toast');
      el.textContent = msg;
      el.style.display = 'block';
      clearTimeout(window._tTimer);
      window._tTimer = setTimeout(() => { el.style.display = 'none'; }, 2800);
    }

    function playChime() {
      if (!soundEnabled) return;
      try {
        const ctx = new (window.AudioContext || window.webkitAudioContext)();
        const o = ctx.createOscillator();
        const g = ctx.createGain();
        o.type = 'sine';
        o.frequency.setValueAtTime(740, ctx.currentTime);
        o.frequency.exponentialRampToValueAtTime(1040, ctx.currentTime + 0.08);
        g.gain.setValueAtTime(0.06, ctx.currentTime);
        g.gain.exponentialRampToValueAtTime(0.001, ctx.currentTime + 0.16);
        o.connect(g); g.connect(ctx.destination);
        o.start(); o.stop(ctx.currentTime + 0.17);
      } catch (e) {}
    }

    async function api(url, body = null, timeoutMs = 8000) {
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), timeoutMs);
      try {
        const opts = body === null
          ? { method: 'GET', signal: ctrl.signal, cache: 'no-store' }
          : {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ ...body, sid: TAB_SID }),
              signal: ctrl.signal,
            };
        const r = await fetch(url, opts);
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return await r.json();
      } finally {
        clearTimeout(timer);
      }
    }

    // ==================== THEME & DRAWER ====================
    function applyPrefs() {
      const isDark = localStorage.getItem('telepubsub_dark') === '1';
      document.body.classList.toggle('dark', isDark);
      document.getElementById('darkSwitch').classList.toggle('on', isDark);
      document.getElementById('soundSwitch').classList.toggle('on', soundEnabled);
    }
    function toggleDarkMode() {
      const next = !document.body.classList.contains('dark');
      localStorage.setItem('telepubsub_dark', next ? '1' : '0');
      applyPrefs();
      renderMessages(true);
    }
    function toggleSound() {
      soundEnabled = !soundEnabled;
      localStorage.setItem('telepubsub_sound', soundEnabled ? '1' : '0');
      applyPrefs();
      toast(soundEnabled ? 'Đã bật âm báo tin nhắn' : 'Đã tắt âm báo');
    }
    function openDrawer() {
      document.getElementById('drawer').classList.add('open');
      document.getElementById('drawerBackdrop').classList.add('open');
      document.getElementById('renameInput').value = state.name || '';
    }
    function closeDrawer() {
      document.getElementById('drawer').classList.remove('open');
      document.getElementById('drawerBackdrop').classList.remove('open');
    }
    function openLoginModal() {
      document.getElementById('btnCancelLogin').style.display = state.connected ? 'inline-block' : 'none';
      document.getElementById('loginModal').classList.add('open');
      setTimeout(() => document.getElementById('loginName').focus(), 50);
    }
    function closeLoginModal() {
      document.getElementById('loginModal').classList.remove('open');
    }
    function openNewTopicModal() {
      if (!state.connected) { openLoginModal(); return; }
      document.getElementById('newTopicInput').value = '';
      document.getElementById('topicModal').classList.add('open');
      setTimeout(() => document.getElementById('newTopicInput').focus(), 50);
    }
    function closeNewTopicModal() {
      document.getElementById('topicModal').classList.remove('open');
    }
    function toggleMobileChat(show) {
      document.getElementById('appRoot').classList.toggle('mobile-chat', show);
    }

    // ==================== CONNECTION & ACTIONS ====================
    let connectInFlight = false;
    async function doConnect() {
      if (connectInFlight) return;
      connectInFlight = true;
      const name = document.getElementById('loginName').value.trim() || ('user_' + Math.floor(100 + Math.random() * 900));
      const host = document.getElementById('loginHost').value.trim() || '__DEFAULT_HOST__';
      const port = parseInt(document.getElementById('loginPort').value, 10) || 9000;
      const topic = document.getElementById('loginTopic').value.trim() || 'chat/chung';

      localStorage.setItem('telepubsub_last_name', name);
      const btn = document.getElementById('btnConnectSubmit');
      btn.disabled = true;
      btn.textContent = 'Đang kết nối...';
      try {
        const res = await api('/api/connect', { host, port, name, topic }, 10000);
        if (res.ok) {
          closeLoginModal();
          activeTopic = topic;
          unreadCounts = {};
          lastSeenMsgId = 0;
          lastRenderedSig = '';
          toast(res.message);
          await pollState(true);
          await refreshServerTopics(false);
          doPing(true);
        } else {
          toast(res.message || 'Kết nối thất bại');
        }
      } catch (err) {
        const msg = err && err.name === 'AbortError'
          ? 'Quá thời gian kết nối (timeout) — hãy bấm thử lại!'
          : ('Lỗi mạng: ' + (err && err.message ? err.message : 'không phản hồi'));
        toast(msg);
      } finally {
        connectInFlight = false;
        btn.disabled = false;
        btn.textContent = 'Bắt đầu trò chuyện';
      }
    }

    async function doDisconnect() {
      closeDrawer();
      try {
        await api('/api/disconnect', {});
      } catch (e) {}
      activeTopic = '';
      unreadCounts = {};
      lastRenderedSig = '';
      state.connected = false;
      toast('Đã ngắt kết nối khỏi Broker');
      await pollState(true);
      openLoginModal();
    }

    async function doRename() {
      const newName = document.getElementById('renameInput').value.trim();
      if (!newName) { toast('Hãy nhập tên mới'); return; }
      try {
        const res = await api('/api/rename', { name: newName });
        toast(res.message || (res.ok ? 'Đã đổi tên' : 'Lỗi đổi tên'));
        if (res.ok) {
          localStorage.setItem('telepubsub_last_name', newName);
          document.getElementById('loginName').value = newName;
          closeDrawer();
          await pollState(true);
        }
      } catch (err) {
        toast('Không đổi được tên (lỗi mạng) — hãy thử lại!');
      }
    }

    async function createOrJoinTopic(topicArg = null) {
      const topic = (topicArg !== null ? topicArg : document.getElementById('newTopicInput').value).trim();
      if (!topic) { toast('Hãy nhập tên kênh'); return; }
      try {
        const res = await api('/api/subscribe', { topic });
        if (res.ok) {
          closeNewTopicModal();
          sbTab = 'joined';
          selectTopic(topic);
          toast(`Đã tham gia kênh #${topic}`);
          await pollState(true);
          await refreshServerTopics(false);
        } else {
          toast(res.message || 'Không thể tham gia kênh');
        }
      } catch (err) {
        toast('Không thể tham gia kênh (lỗi mạng) — hãy thử lại!');
      }
    }

    async function leaveActiveTopic() {
      if (!activeTopic) return;
      const leaving = activeTopic;
      try {
        const res = await api('/api/unsubscribe', { topic: leaving });
        if (res.ok) {
          delete unreadCounts[leaving];
          toast(`Đã rời kênh #${leaving}`);
          await pollState(true);
          activeTopic = state.topics.length ? state.topics[0] : '';
          lastRenderedSig = '';
          renderAll();
          await refreshServerTopics(false);
        } else {
          toast(res.message || 'Lỗi rời kênh');
        }
      } catch (err) {
        toast('Không rời được kênh (lỗi mạng) — hãy thử lại!');
      }
    }

    async function doPing(silent = false) {
      if (!state.connected) {
        if (!silent) toast('Chưa kết nối tới Broker');
        return;
      }
      try {
        const res = await api('/api/ping', {});
        if (res.ok) {
          const rttStr = Number(res.rtt_ms).toFixed(2);
          document.getElementById('rttText').textContent = `${rttStr} ms`;
          if (!silent) toast(`Ping Broker: ${rttStr} ms`);
        } else if (!silent) {
          toast(res.message || 'Ping thất bại');
        }
      } catch (err) {
        if (!silent) toast('Ping thất bại (mất kết nối tới máy chủ)');
      }
    }

    async function refreshServerTopics(showToast = false) {
      if (!state.connected) return;
      try {
        const res = await api('/api/topics', {});
        if (res.ok) {
          serverTopics = res.topics || [];
          document.getElementById('cntDiscover').textContent = serverTopics.length;
          renderSidebar();
          renderHeader();
          if (showToast) toast(`Tìm thấy ${serverTopics.length} kênh trên Server`);
        }
      } catch (err) {
        if (showToast) toast('Không tải được danh sách kênh (lỗi mạng)');
      }
    }

    // ==================== MESSAGING & REPLY ====================
    function parseWireMessage(text) {
      // Optional reply quote format: "↩ @sender: snippet\nbody"
      const m = String(text || '').match(/^↩\s*@([^:\n]{1,48}):\s*([^\n]*)\n([\s\S]*)$/);
      if (m) {
        return { quoteWho: m[1], quoteTxt: m[2], body: m[3] };
      }
      return { quoteWho: null, quoteTxt: null, body: String(text || '') };
    }

    function startReply(sender, rawText) {
      const parsed = parseWireMessage(rawText);
      const cleanSender = String(sender || 'Ai đó').replace(/\s*\(Bạn\)$/, '');
      const snippet = parsed.body.replace(/\s+/g, ' ').trim().slice(0, 72);
      replyTarget = { sender: cleanSender, snippet };
      document.getElementById('replyWho').textContent = `Trả lời ${cleanSender}`;
      document.getElementById('replyTxt').textContent = snippet;
      document.getElementById('replyBar').classList.add('show');
      document.getElementById('msgInput').focus();
    }
    function cancelReply() {
      replyTarget = null;
      document.getElementById('replyBar').classList.remove('show');
    }

    function autoGrow(el) {
      el.style.height = 'auto';
      el.style.height = Math.min(el.scrollHeight, 130) + 'px';
    }
    function handleComposerKey(e) {
      if (e.key === 'Enter' && !e.shiftKey) {
        e.preventDefault();
        sendMessage();
      }
    }

    let sendInFlight = false;
    async function sendMessage() {
      if (sendInFlight) return;
      if (!state.connected) { openLoginModal(); return; }
      if (!activeTopic) {
        toast('Hãy chọn hoặc tạo một kênh trước khi nhắn tin');
        openNewTopicModal();
        return;
      }
      const input = document.getElementById('msgInput');
      const raw = input.value.trim();
      if (!raw) return;

      const savedReply = replyTarget ? { ...replyTarget } : null;
      let payload = raw;
      if (savedReply) {
        payload = `↩ @${savedReply.sender}: ${savedReply.snippet}\n${raw}`;
      }
      sendInFlight = true;
      input.value = '';
      autoGrow(input);
      cancelReply();
      closeEmoji();

      try {
        const res = await api('/api/publish', { topic: activeTopic, text: payload }, 10000);
        if (!res.ok) {
          toast(res.message || 'Gửi tin thất bại');
          input.value = raw;
          autoGrow(input);
        } else {
          await pollState(true);
        }
      } catch (err) {
        const msg = err && err.name === 'AbortError'
          ? 'Gửi tin quá hạn (timeout) — tin nhắn đã được giữ lại để gửi lại!'
          : 'Mất kết nối tới máy chủ — tin nhắn đã được giữ lại, hãy thử gửi lại!';
        toast(msg);
        input.value = raw;
        autoGrow(input);
      } finally {
        sendInFlight = false;
      }
    }

    // ==================== EMOJI & IN-CHAT SEARCH ====================
    function initEmojis() {
      document.getElementById('emojiGrid').innerHTML = EMOJIS.map(e =>
        `<button class="emoji-btn" type="button" onclick="insertEmoji('${e}')">${e}</button>`
      ).join('');
    }
    function toggleEmoji() { document.getElementById('emojiPop').classList.toggle('open'); }
    function closeEmoji() { document.getElementById('emojiPop').classList.remove('open'); }
    function insertEmoji(ch) {
      const inp = document.getElementById('msgInput');
      const start = inp.selectionStart || inp.value.length;
      inp.value = inp.value.slice(0, start) + ch + inp.value.slice(inp.selectionEnd || start);
      inp.focus();
      inp.setSelectionRange(start + ch.length, start + ch.length);
      autoGrow(inp);
    }

    function toggleInChatSearch(force) {
      const bar = document.getElementById('inChatSearchBar');
      const next = typeof force === 'boolean' ? force : !bar.classList.contains('open');
      bar.classList.toggle('open', next);
      if (next) {
        document.getElementById('inChatQuery').focus();
      } else {
        document.getElementById('inChatQuery').value = '';
        renderMessages(true);
      }
    }

    // ==================== SIDEBAR & RENDERING ====================
    function switchSbTab(tab) {
      sbTab = tab;
      document.getElementById('tabJoined').classList.toggle('active', tab === 'joined');
      document.getElementById('tabDiscover').classList.toggle('active', tab === 'discover');
      if (tab === 'discover') refreshServerTopics(false);
      renderSidebar();
    }

    function selectTopic(topic) {
      activeTopic = topic;
      unreadCounts[topic] = 0;
      cancelReply();
      lastRenderedSig = '';
      updateDocumentTitle();
      renderAll();
      toggleMobileChat(true);
      setTimeout(() => document.getElementById('msgInput').focus(), 40);
    }

    function updateDocumentTitle() {
      const totalUnread = Object.values(unreadCounts).reduce((a, b) => a + b, 0);
      document.title = totalUnread > 0
        ? `(${totalUnread}) TelePubSub — ${activeTopic || 'IT4062'}`
        : (activeTopic ? `#${activeTopic} — TelePubSub` : 'TelePubSub — IT4062 Đề tài 16');
    }

    function getLastMessageForTopic(topic) {
      for (let i = state.messages.length - 1; i >= 0; i--) {
        const m = state.messages[i];
        if (m.topic === topic && m.kind === 'msg') return m;
      }
      return null;
    }

    function renderSidebar() {
      const list = document.getElementById('chatList');
      const q = document.getElementById('sbSearch').value.trim().toLowerCase();
      document.getElementById('cntJoined').textContent = state.topics.length;
      document.getElementById('cntDiscover').textContent = serverTopics.length;

      if (sbTab === 'joined') {
        const items = state.topics.filter(t => !q || t.toLowerCase().includes(q));
        if (!items.length) {
          list.innerHTML = `<div class="sb-empty">${
            state.connected
              ? 'Chưa theo dõi kênh nào.<br/>Bấm nút <b>bút xanh</b> ở góc dưới hoặc mở tab <b>Khám phá</b> để tham gia!'
              : 'Chưa kết nối tới Broker.'
          }</div>`;
          return;
        }
        // Sort by most recent message timestamp while keeping stable order
        const sorted = [...items].sort((a, b) => {
          const ma = getLastMessageForTopic(a);
          const mb = getLastMessageForTopic(b);
          return (mb ? mb.id : 0) - (ma ? ma.id : 0);
        });

        list.innerHTML = sorted.map(t => {
          const isAct = t === activeTopic;
          const last = getLastMessageForTopic(t);
          const unread = unreadCounts[t] || 0;
          let previewHtml = 'Chưa có tin nhắn';
          let timeStr = '';
          if (last) {
            const p = parseWireMessage(last.text);
            const who = last.mine ? 'Bạn' : last.sender;
            previewHtml = `<strong>${esc(who)}:</strong> ${esc(p.body)}`;
            timeStr = (last.time || '').slice(0, 5);
          }
          return `
            <div class="chat-row ${isAct ? 'active' : ''}" onclick="selectTopic('${esc(t).replace(/'/g, "\\'")}')">
              <div class="avatar" style="background:${avatarBg(t)}">${esc(initials(t))}</div>
              <div class="chat-row-body">
                <div class="chat-row-top">
                  <div class="chat-name"># ${esc(t)}</div>
                  <div class="chat-time">${esc(timeStr)}</div>
                </div>
                <div class="chat-row-bottom">
                  <div class="chat-preview">${previewHtml}</div>
                  ${unread > 0 ? `<span class="unread-badge">${unread}</span>` : ''}
                </div>
              </div>
            </div>`;
        }).join('');
      } else {
        const items = serverTopics.filter(t => !q || (t.topic || '').toLowerCase().includes(q));
        if (!items.length) {
          list.innerHTML = `<div class="sb-empty">Không có kênh nào trên Server.<br/>Hãy bấm nút <b>bút xanh</b> để tạo kênh đầu tiên!</div>`;
          return;
        }
        list.innerHTML = items.map(t => {
          const tName = t.topic || '';
          const joined = state.topics.includes(tName);
          const safeName = esc(tName).replace(/'/g, "\\'");
          return `
            <div class="chat-row" onclick="${joined ? `selectTopic('${safeName}')` : `createOrJoinTopic('${safeName}')`}">
              <div class="avatar" style="background:${avatarBg(tName)}">${esc(initials(tName))}</div>
              <div class="chat-row-body">
                <div class="chat-row-top">
                  <div class="chat-name"># ${esc(tName)}</div>
                </div>
                <div class="chat-row-bottom">
                  <div class="chat-preview">${t.subscribers} thành viên • ${t.published} tin nhắn</div>
                </div>
              </div>
              <button class="join-chip ${joined ? 'joined' : ''}" onclick="event.stopPropagation(); ${joined ? `selectTopic('${safeName}')` : `createOrJoinTopic('${safeName}')`}">
                ${joined ? 'Đã vào' : 'Tham gia'}
              </button>
            </div>`;
        }).join('');
      }
    }

    function renderHeader() {
      const av = document.getElementById('hdrAvatar');
      const title = document.getElementById('hdrTitle');
      const sub = document.getElementById('hdrSub');
      const leaveBtn = document.getElementById('btnLeaveTopic');
      const dot = document.getElementById('dotLive');
      const rtt = document.getElementById('rttText');

      dot.classList.toggle('off', !state.connected);
      if (!state.connected) {
        rtt.textContent = 'Chưa kết nối';
      } else if (rtt.textContent === 'Chưa kết nối') {
        rtt.textContent = 'Online';
      }

      // Drawer profile
      const dAv = document.getElementById('drawerAvatar');
      if (state.connected) {
        dAv.textContent = initials(state.name);
        dAv.style.background = avatarBg(state.name);
        document.getElementById('drawerName').textContent = state.name;
        document.getElementById('drawerSub').textContent = `Đã kết nối • ${state.host}:${state.port}`;
        document.getElementById('drawerDisconnectBtn').style.display = 'flex';
      } else {
        dAv.textContent = '?';
        document.getElementById('drawerName').textContent = 'Chưa kết nối';
        document.getElementById('drawerSub').textContent = 'Bấm Cấu hình máy chủ để kết nối';
        document.getElementById('drawerDisconnectBtn').style.display = 'none';
      }

      if (activeTopic) {
        av.textContent = initials(activeTopic);
        av.style.background = avatarBg(activeTopic);
        title.textContent = `# ${activeTopic}`;
        const info = serverTopics.find(x => x.topic === activeTopic);
        if (info) {
          sub.textContent = `${info.subscribers} thành viên • ${info.published} tin nhắn trên Broker`;
          sub.classList.add('online');
        } else {
          sub.textContent = state.connected ? 'Đang hoạt động • Kênh Pub/Sub' : 'Ngoại tuyến';
          sub.classList.toggle('online', state.connected);
        }
        leaveBtn.style.display = state.connected ? 'inline-flex' : 'none';
      } else {
        av.textContent = 'PS';
        av.style.background = 'linear-gradient(135deg,#37aee2,#1e96c8)';
        title.textContent = 'TelePubSub';
        sub.textContent = state.connected ? `Xin chào ${state.name} — chọn kênh bên trái` : 'Chưa kết nối';
        sub.classList.remove('online');
        leaveBtn.style.display = 'none';
      }

      document.getElementById('btnSend').disabled = !(state.connected && activeTopic);
      document.getElementById('msgInput').placeholder = activeTopic
        ? `Nhắn tin vào #${activeTopic}...`
        : 'Chọn một kênh để bắt đầu nhắn tin...';
    }

    function renderMessages(force = false) {
      const wrap = document.getElementById('msgWrap');
      const inner = document.getElementById('msgInner');
      const query = document.getElementById('inChatQuery').value.trim().toLowerCase();

      if (!activeTopic) {
        if (force || lastRenderedSig !== 'EMPTY') {
          lastRenderedSig = 'EMPTY';
          inner.innerHTML = `<div class="stage-empty">Chọn một kênh ở cột bên trái hoặc bấm nút <b>bút xanh</b> để tạo kênh mới!</div>`;
        }
        return;
      }

      const list = state.messages.filter(m => {
        if (m.topic && m.topic !== activeTopic) return false;
        if (!m.topic && m.kind === 'sys') return true;
        if (query && m.kind === 'msg') {
          return (m.text + ' ' + m.sender).toLowerCase().includes(query);
        }
        return true;
      });

      const sig = `${activeTopic}|${query}|${list.length}|${list.length ? list[list.length - 1].id : 0}`;
      if (!force && sig === lastRenderedSig) return;
      const nearBottom = wrap.scrollHeight - wrap.scrollTop - wrap.clientHeight < 120;
      lastRenderedSig = sig;

      if (!list.length) {
        inner.innerHTML = `<div class="stage-empty">Chưa có tin nhắn nào trong <b>#${esc(activeTopic)}</b>.<br/>Hãy gửi lời chào đầu tiên!</div>`;
        return;
      }

      let html = '';
      for (let i = 0; i < list.length; i++) {
        const m = list[i];
        if (m.kind === 'sys') {
          html += `<div class="sys-pill">${esc(m.text)}</div>`;
          continue;
        }
        const prev = i > 0 ? list[i - 1] : null;
        const next = i + 1 < list.length ? list[i + 1] : null;
        const samePrev = prev && prev.kind === 'msg' && prev.sender === m.sender && prev.mine === m.mine;
        const sameNext = next && next.kind === 'msg' && next.sender === m.sender && next.mine === m.mine;
        const parsed = parseWireMessage(m.text);
        const timeHHMM = (m.time || '').slice(0, 5);
        const safeSender = esc(m.sender).replace(/'/g, "\\'");
        const safeRaw = encodeURIComponent(m.text);

        if (m.mine) {
          html += `
            <div class="msg-row out">
              <div class="bubble">
                ${parsed.quoteWho ? `
                  <div class="bubble-quote">
                    <div class="bubble-quote-who">${esc(parsed.quoteWho)}</div>
                    <div class="bubble-quote-text">${esc(parsed.quoteTxt)}</div>
                  </div>` : ''}
                <span class="bubble-text">${linkify(parsed.body)}</span>
                <span class="bubble-meta">
                  ${esc(timeHHMM)}
                  <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round">
                    <polyline points="1 13 5 17 13 9"/><polyline points="8 13 12 17 22 7"/>
                  </svg>
                </span>
              </div>
              <button class="reply-hover-btn" title="Trả lời" onclick="startReply('${safeSender}', decodeURIComponent('${safeRaw}'))">
                <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><polyline points="9 17 4 12 9 7"/><path d="M20 18v-2a4 4 0 0 0-4-4H4"/></svg>
              </button>
            </div>`;
        } else {
          html += `
            <div class="msg-row in">
              <div class="msg-avatar-slot">
                ${!sameNext ? `<div class="avatar xs" style="background:${avatarBg(m.sender)}">${esc(initials(m.sender))}</div>` : ''}
              </div>
              <div class="bubble">
                ${!samePrev ? `<div class="bubble-sender" style="color:${senderColor(m.sender)}">${esc(m.sender)}</div>` : ''}
                ${parsed.quoteWho ? `
                  <div class="bubble-quote">
                    <div class="bubble-quote-who">${esc(parsed.quoteWho)}</div>
                    <div class="bubble-quote-text">${esc(parsed.quoteTxt)}</div>
                  </div>` : ''}
                <span class="bubble-text">${linkify(parsed.body)}</span>
                <span class="bubble-meta">${esc(timeHHMM)}</span>
              </div>
              <button class="reply-hover-btn" title="Trả lời" onclick="startReply('${safeSender}', decodeURIComponent('${safeRaw}'))">
                <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><polyline points="9 17 4 12 9 7"/><path d="M20 18v-2a4 4 0 0 0-4-4H4"/></svg>
              </button>
            </div>`;
        }
      }
      inner.innerHTML = html;
      if (nearBottom || force) {
        wrap.scrollTop = wrap.scrollHeight;
      }
    }

    function renderAll() {
      renderSidebar();
      renderHeader();
      renderMessages(false);
    }

    // ==================== POLLING ====================
    let pollErrCount = 0;
    async function pollState(force = false) {
      if (pollInFlight) return;
      if (!force && !state.connected) return;
      pollInFlight = true;
      try {
        const s = await api('/api/state?sid=' + encodeURIComponent(TAB_SID), null, 6000);
        if (pollErrCount >= 3) {
          toast('Đã khôi phục kết nối mạng tới máy chủ!');
          document.getElementById('rttText').textContent = 'Online';
        }
        pollErrCount = 0;
        const prevIds = lastSeenMsgId;
        let incomingOther = false;
        for (const m of (s.messages || [])) {
          if (m.id > lastSeenMsgId) {
            lastSeenMsgId = m.id;
            if (prevIds > 0 && m.kind === 'msg' && !m.mine) {
              incomingOther = true;
              if (m.topic && m.topic !== activeTopic) {
                unreadCounts[m.topic] = (unreadCounts[m.topic] || 0) + 1;
              }
            }
          }
        }
        if (incomingOther) playChime();

        state = s;
        if (state.connected) {
          closeLoginModal();
        }
        if (state.connected && !activeTopic && state.topics.length) {
          activeTopic = state.topics[0];
        }
        if (activeTopic && state.connected && !state.topics.includes(activeTopic)) {
          activeTopic = state.topics.length ? state.topics[0] : '';
        }
        updateDocumentTitle();
        renderAll();

        topicsTick++;
        if (state.connected && topicsTick % 6 === 0) {
          refreshServerTopics(false);
        }
      } catch (e) {
        pollErrCount++;
        if (pollErrCount === 3) {
          document.getElementById('dotLive').classList.add('off');
          document.getElementById('rttText').textContent = 'Mất mạng...';
          toast('Đang mất kết nối mạng tới VPS — hệ thống đang tự thử lại...');
        }
      } finally {
        pollInFlight = false;
      }
    }

    // Close emoji popover when clicking outside
    document.addEventListener('click', (e) => {
      const pop = document.getElementById('emojiPop');
      if (pop.classList.contains('open') && !e.target.closest('.emoji-pop') && !e.target.closest('.composer-row')) {
        closeEmoji();
      }
    });

    // Init
    applyPrefs();
    initEmojis();
    const savedName = localStorage.getItem('telepubsub_last_name') || ('user_' + Math.floor(100 + Math.random() * 900));
    document.getElementById('loginName').value = savedName;
    pollState(true);
    setInterval(() => pollState(false), 1200);
  </script>
</body>
</html>
"""


class TelegramUserSession:
    """Wraps 1 subscriber socket + 1 publisher socket behind one Telegram-style user identity."""

    def __init__(self, sid: str):
        self.sid = sid
        self.lock = threading.Lock()
        self.last_seen = time.monotonic()
        self.name = "user"
        self.host = "127.0.0.1"
        self.port = 9000
        self.pub = PubSubSession(f"{sid}_pub", is_subscriber=False, max_logs=80)
        self.sub = PubSubSession(f"{sid}_sub", is_subscriber=True, max_logs=300)
        self._last_sub_log_id = 0
        self._msg_seq = 0
        self.messages = []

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
        if len(self.messages) > 400:
            self.messages = self.messages[-320:]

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

        if initial_topic:
            ok_t, msg_t = self.subscribe(initial_topic)
            if ok_t:
                return True, f"Đã kết nối & vào kênh #{initial_topic}!"
            return True, f"Đã kết nối, nhưng chưa vào được #{initial_topic}: {msg_t}"
        return True, f"Đã kết nối thành công tới {host}:{port}!"

    def disconnect(self):
        self.touch()
        self.pub.disconnect()
        self.sub.disconnect()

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
            self._add_ui_msg("sys", f"Bạn đã đổi tên từ '{old_name}' sang '{new_name}'")
        return True, f"Đã đổi tên thành '{new_name}'!"

    def subscribe(self, topic: str):
        self.touch()
        ok, msg = self.sub.subscribe(topic)
        if ok:
            with self.lock:
                self._add_ui_msg("sys", f"Bạn đã tham gia kênh #{topic}", topic=topic)
        return ok, msg

    def unsubscribe(self, topic: str):
        self.touch()
        ok, msg = self.sub.unsubscribe(topic)
        return ok, msg

    def publish(self, topic: str, text: str):
        self.touch()
        wire_payload = f"[{self.name}] {text}"
        ok, ack_msg, _ = self.pub.publish(topic, wire_payload)
        if ok:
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
                    if " | " in raw_msg:
                        raw_msg = raw_msg.split(" | ", 1)[1]
                    sender = "Người dùng"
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
                    self._add_ui_msg("sys", f"Lỗi kết nối: {item['message']}")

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


class TelegramSessionRegistry:
    MAX_SESSIONS = 80
    IDLE_TTL_SEC = 900.0

    def __init__(self, default_host: str, default_port: int):
        self.default_host = default_host
        self.default_port = default_port
        self._lock = threading.Lock()
        self._sessions: dict[str, TelegramUserSession] = {}
        self._stop = threading.Event()
        threading.Thread(target=self._reaper_loop, daemon=True).start()

    def get(self, sid: str) -> TelegramUserSession:
        sid = (sid or "default").strip()[:64]
        with self._lock:
            sess = self._sessions.get(sid)
            if sess is None:
                if len(self._sessions) >= self.MAX_SESSIONS:
                    oldest_sid = min(self._sessions, key=lambda k: self._sessions[k].last_seen)
                    old = self._sessions.pop(oldest_sid)
                    old.disconnect()
                sess = TelegramUserSession(sid)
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


class FastHTTPServer(ThreadingHTTPServer):
    request_queue_size = 128
    allow_reuse_address = True
    daemon_threads = True


def make_telegram_handler(reg: TelegramSessionRegistry):
    class TelegramHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        timeout = 30.0

        def setup(self):
            self.request.settimeout(self.timeout)
            super().setup()

        def handle(self):
            try:
                super().handle()
            except (TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
                pass

        def log_message(self, format, *args):  # noqa: A002
            return

        def _send_json(self, obj: dict, status: int = HTTPStatus.OK):
            raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "keep-alive")
            self.send_header("Keep-Alive", "timeout=25, max=200")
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
                    TELEGRAM_HTML.replace("__DEFAULT_HOST__", reg.default_host)
                    .replace("__DEFAULT_PORT__", str(reg.default_port))
                    .encode("utf-8")
                )
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html)))
                self.send_header("Connection", "keep-alive")
                self.send_header("Keep-Alive", "timeout=25, max=200")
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

    return TelegramHandler


def main():
    parser = argparse.ArgumentParser(description="Telegram-Style Messenger GUI for IT4062 Pub/Sub Framework")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP bind IP (use 0.0.0.0 on VPS to share via browser)")
    parser.add_argument("--port", type=int, default=8082, help="HTTP port (default 8082)")
    parser.add_argument("--broker-host", default="103.82.193.169", help="Default Pub/Sub Broker IP")
    parser.add_argument("--broker-port", type=int, default=9000, help="Default Pub/Sub Broker Port")
    parser.add_argument("--no-browser", action="store_true", help="Do not auto-open browser")
    args = parser.parse_args()

    reg = TelegramSessionRegistry(default_host=args.broker_host, default_port=args.broker_port)
    server = FastHTTPServer((args.host, args.port), make_telegram_handler(reg))
    display_host = "127.0.0.1" if args.host == "0.0.0.0" else args.host
    url = f"http://{display_host}:{args.port}/"

    print("===================================================================")
    print("  TelePubSub (Telegram-Style GUI) is running")
    print(f"  Listening on: {args.host}:{args.port} -> {url}")
    print(f"  Default Broker: {args.broker_host}:{args.broker_port}")
    print("  Press Ctrl+C to quit.")
    print("===================================================================")

    if not args.no_browser:
        threading.Timer(0.5, lambda: webbrowser.open(url)).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[TelePubSub] Shutting down...")
    finally:
        reg.shutdown_all()
        server.server_close()


if __name__ == "__main__":
    main()
