#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Native Desktop GUI (Tkinter) for IT4062 Project 16 (Pub/Sub Framework).

Shares protocol logic cleanly with gui/pubsub_core.py.
If Tkinter is unavailable (e.g. minimal Ubuntu without python3-tk), automatically
falls back to launching the Web Dashboard GUI (gui/web_gui.py).

Run:
    python gui/desktop_gui.py
"""

import os
import sys
import threading
import time

GUI_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(GUI_DIR)
if GUI_DIR not in sys.path:
    sys.path.insert(0, GUI_DIR)

try:
    import tkinter as tk
    from tkinter import messagebox, scrolledtext, ttk
    HAS_TK = True
except ImportError:
    HAS_TK = False

from pubsub_core import (  # noqa: E402
    BenchmarkRunner,
    FRAME_HEADER_SIZE,
    LocalBrokerController,
    MSG_PUBLISH,
    PubSubSession,
    pack_frame,
    run_resilience_checks,
)


class PubSubDesktopApp:
    def __init__(self, root: "tk.Tk"):
        self.root = root
        self.root.title("IT4062 Đề tài 16 — Publish/Subscribe Desktop Studio")
        self.root.geometry("1280x820")
        self.root.minsize(1020, 680)
        self.root.configure(bg="#0f172a")

        self.pub = PubSubSession("pub", is_subscriber=False)
        self.fast = PubSubSession("fast", is_subscriber=True)
        self.slow = PubSubSession("slow", is_subscriber=True)
        self.benchmark = BenchmarkRunner()
        self.local_broker = LocalBrokerController(PROJECT_ROOT)
        self._last_log_id = {"pub": 0, "fast": 0, "slow": 0}
        self._last_broker_log_len = 0
        self._burst_running = False

        self._setup_style()
        self._build_ui()
        self.root.protocol("WM_DELETE_WINDOW", self.on_close)
        self.root.after(250, self._poll_ui)

    def _setup_style(self):
        style = ttk.Style()
        try:
            style.theme_use("clam")
        except Exception:
            pass
        style.configure("TFrame", background="#0f172a")
        style.configure("Card.TFrame", background="#111827", relief="solid", borderwidth=1)
        style.configure("TLabel", background="#0f172a", foreground="#e2e8f0", font=("Segoe UI", 10))
        style.configure("Card.TLabel", background="#111827", foreground="#e2e8f0", font=("Segoe UI", 10))
        style.configure("Header.TLabel", background="#172554", foreground="#f8fafc", font=("Segoe UI", 12, "bold"))
        style.configure("Title.TLabel", background="#111827", foreground="#93c5fd", font=("Segoe UI", 11, "bold"))
        style.configure("TButton", font=("Segoe UI", 9, "bold"), padding=5)
        style.configure("TNotebook", background="#0f172a", borderwidth=0)
        style.configure("TNotebook.Tab", padding=[12, 6], font=("Segoe UI", 10, "bold"))
        style.configure("Treeview", background="#0b1120", foreground="#e2e8f0", fieldbackground="#0b1120", rowheight=24)
        style.configure("Treeview.Heading", background="#1e293b", foreground="#93c5fd", font=("Segoe UI", 9, "bold"))

    def _build_ui(self):
        # Top Header Bar
        top = tk.Frame(self.root, bg="#172554", padx=12, pady=10)
        top.pack(fill="x")

        tk.Label(
            top,
            text="IT4062 Đề tài 16 — Publish/Subscribe Framework Studio",
            bg="#172554",
            fg="#f8fafc",
            font=("Segoe UI", 13, "bold"),
        ).pack(side="left")

        ctrl = tk.Frame(top, bg="#172554")
        ctrl.pack(side="right")

        tk.Label(ctrl, text="Broker IP:", bg="#172554", fg="#cbd5e1", font=("Segoe UI", 9)).pack(side="left", padx=(0, 4))
        self.var_host = tk.StringVar(value="127.0.0.1")
        tk.Entry(ctrl, textvariable=self.var_host, width=16, bg="#0f172a", fg="#f8fafc", insertbackground="#fff").pack(side="left", padx=(0, 8))

        tk.Label(ctrl, text="Port:", bg="#172554", fg="#cbd5e1", font=("Segoe UI", 9)).pack(side="left", padx=(0, 4))
        self.var_port = tk.StringVar(value="9000")
        tk.Entry(ctrl, textvariable=self.var_port, width=6, bg="#0f172a", fg="#f8fafc", insertbackground="#fff").pack(side="left", padx=(0, 8))

        tk.Button(ctrl, text="Localhost", bg="#334155", fg="#fff", relief="flat", command=lambda: self.var_host.set("127.0.0.1")).pack(side="left", padx=2)
        tk.Button(ctrl, text="VM LAN", bg="#334155", fg="#fff", relief="flat", command=lambda: self.var_host.set("10.159.84.165")).pack(side="left", padx=2)
        tk.Button(ctrl, text="Kết nối 3 Client Demo", bg="#059669", fg="#fff", relief="flat", font=("Segoe UI", 9, "bold"), command=self.connect_all).pack(side="left", padx=(8, 4))
        tk.Button(ctrl, text="Ngắt tất cả", bg="#dc2626", fg="#fff", relief="flat", font=("Segoe UI", 9, "bold"), command=self.disconnect_all).pack(side="left", padx=2)
        tk.Button(ctrl, text="Ping RTT", bg="#7c3aed", fg="#fff", relief="flat", font=("Segoe UI", 9, "bold"), command=self.do_ping).pack(side="left", padx=4)

        self.lbl_rtt = tk.Label(ctrl, text="RTT: --", bg="#1e293b", fg="#94a3b8", padx=8, pady=3, font=("Segoe UI", 9, "bold"))
        self.lbl_rtt.pack(side="left", padx=(4, 0))

        # Notebook Tabs
        self.nb = ttk.Notebook(self.root)
        self.nb.pack(fill="both", expand=True, padx=10, pady=8)

        self.tab_demo = ttk.Frame(self.nb)
        self.tab_topics = ttk.Frame(self.nb)
        self.tab_lab = ttk.Frame(self.nb)

        self.nb.add(self.tab_demo, text="  1. Pub/Sub & Slow Subscriber Demo  ")
        self.nb.add(self.tab_topics, text="  2. Topics & Broker Logs  ")
        self.nb.add(self.tab_lab, text="  3. Stress Benchmark & Resilience Lab  ")

        self._build_demo_tab()
        self._build_topics_tab()
        self._build_lab_tab()

    def _build_demo_tab(self):
        # Comparison banner
        comp = tk.Frame(self.tab_demo, bg="#111827", padx=10, pady=8, highlightbackground="#2d3b52", highlightthickness=1)
        comp.pack(fill="x", pady=(4, 8))

        self.lbl_compare = tk.Label(
            comp,
            text="So sánh High-Watermark Flow Control: Bắn Burst ~700 tin để thấy Fast Subscriber nhận 100% còn Slow Subscriber tự cắt tải không làm nghẽn Server.",
            bg="#111827",
            fg="#93c5fd",
            font=("Segoe UI", 9, "bold"),
        )
        self.lbl_compare.pack(anchor="w")

        bars = tk.Frame(comp, bg="#111827")
        bars.pack(fill="x", pady=(4, 0))
        bars.columnconfigure(0, weight=1)
        bars.columnconfigure(1, weight=1)

        self.lbl_fast_bar = tk.Label(bars, text="Fast Sub (0 ms): 0 / 0", bg="#111827", fg="#34d399", font=("Segoe UI", 9))
        self.lbl_fast_bar.grid(row=0, column=0, sticky="w")
        self.pb_fast = ttk.Progressbar(bars, maximum=100)
        self.pb_fast.grid(row=1, column=0, sticky="ew", padx=(0, 12))

        self.lbl_slow_bar = tk.Label(bars, text="Slow Sub: 0 / 0 (Drop phát hiện: 0)", bg="#111827", fg="#fbbf24", font=("Segoe UI", 9))
        self.lbl_slow_bar.grid(row=0, column=1, sticky="w")
        self.pb_slow = ttk.Progressbar(bars, maximum=100)
        self.pb_slow.grid(row=1, column=1, sticky="ew")

        # 3 Columns: Publisher | Fast Sub | Slow Sub
        cols = tk.Frame(self.tab_demo, bg="#0f172a")
        cols.pack(fill="both", expand=True)
        for c in range(3):
            cols.columnconfigure(c, weight=1, uniform="cols")
        cols.rowconfigure(0, weight=1)

        # --- Column 1: Publisher ---
        f_pub = tk.Frame(cols, bg="#111827", padx=10, pady=10, highlightbackground="#2d3b52", highlightthickness=1)
        f_pub.grid(row=0, column=0, sticky="nsew", padx=(0, 6))

        hdr_p = tk.Frame(f_pub, bg="#111827")
        hdr_p.pack(fill="x")
        tk.Label(hdr_p, text="Publisher Console", bg="#111827", fg="#f8fafc", font=("Segoe UI", 11, "bold")).pack(side="left")
        self.lbl_pub_status = tk.Label(hdr_p, text="Disconnected", bg="#1e293b", fg="#94a3b8", padx=8, pady=2, font=("Segoe UI", 8, "bold"))
        self.lbl_pub_status.pack(side="right")

        r1 = tk.Frame(f_pub, bg="#111827")
        r1.pack(fill="x", pady=(8, 4))
        tk.Label(r1, text="ID:", bg="#111827", fg="#94a3b8").pack(side="left")
        self.var_pub_id = tk.StringVar(value="pub_desktop")
        tk.Entry(r1, textvariable=self.var_pub_id, bg="#0f172a", fg="#fff", insertbackground="#fff").pack(side="left", fill="x", expand=True, padx=6)
        tk.Button(r1, text="Connect", bg="#059669", fg="#fff", relief="flat", command=lambda: self.connect_one("pub")).pack(side="left", padx=2)
        tk.Button(r1, text="Ngắt", bg="#dc2626", fg="#fff", relief="flat", command=lambda: self.disconnect_one("pub")).pack(side="left")

        r2 = tk.Frame(f_pub, bg="#111827")
        r2.pack(fill="x", pady=4)
        tk.Label(r2, text="Topic:", bg="#111827", fg="#94a3b8").pack(side="left")
        self.var_pub_topic = tk.StringVar(value="news/tech")
        tk.Entry(r2, textvariable=self.var_pub_topic, bg="#0f172a", fg="#fff", insertbackground="#fff").pack(side="left", fill="x", expand=True, padx=6)
        tk.Button(r2, text="news/tech", bg="#334155", fg="#fff", relief="flat", command=lambda: self.set_quick_topic("news/tech")).pack(side="left", padx=2)
        tk.Button(r2, text="iot/temp", bg="#334155", fg="#fff", relief="flat", command=lambda: self.set_quick_topic("iot/temp")).pack(side="left")

        tk.Label(f_pub, text="Nội dung Payload:", bg="#111827", fg="#94a3b8", anchor="w").pack(fill="x", pady=(4, 2))
        self.txt_pub_payload = tk.Text(f_pub, height=3, bg="#0f172a", fg="#f8fafc", insertbackground="#fff", font=("Consolas", 10))
        self.txt_pub_payload.insert("1.0", "Hello from IT4062 Desktop GUI!")
        self.txt_pub_payload.pack(fill="x")

        r3 = tk.Frame(f_pub, bg="#111827")
        r3.pack(fill="x", pady=6)
        tk.Button(r3, text="Gửi 1 Tin (PUBLISH)", bg="#3b82f6", fg="#fff", relief="flat", font=("Segoe UI", 9, "bold"), command=self.publish_one).pack(side="left", fill="x", expand=True, padx=(0, 4))
        tk.Button(r3, text="Xem Hex 12B", bg="#334155", fg="#fff", relief="flat", command=self.preview_hex).pack(side="left")

        r4 = tk.Frame(f_pub, bg="#111827")
        r4.pack(fill="x", pady=(2, 6))
        tk.Label(r4, text="Burst:", bg="#111827", fg="#93c5fd", font=("Segoe UI", 9, "bold")).pack(side="left")
        self.var_burst_count = tk.StringVar(value="700")
        tk.Entry(r4, textvariable=self.var_burst_count, width=7, bg="#0f172a", fg="#fff").pack(side="left", padx=4)
        tk.Label(r4, text="tin | delay(ms):", bg="#111827", fg="#94a3b8").pack(side="left")
        self.var_burst_delay = tk.StringVar(value="0")
        tk.Entry(r4, textvariable=self.var_burst_delay, width=5, bg="#0f172a", fg="#fff").pack(side="left", padx=4)
        tk.Button(r4, text="Bắn Burst", bg="#d97706", fg="#fff", relief="flat", font=("Segoe UI", 9, "bold"), command=self.publish_burst).pack(side="right")

        self.lbl_pub_hex = tk.Label(f_pub, text="Wire Hex: (bấm Gửi hoặc Xem Hex 12B)", bg="#060b16", fg="#67e8f9", font=("Consolas", 8), anchor="w", justify="left", wraplength=380, padx=6, pady=5)
        self.lbl_pub_hex.pack(fill="x", pady=(0, 6))

        self.lbl_pub_stats = tk.Label(f_pub, text="Đã gửi: 0 | ACK: --", bg="#0f172a", fg="#cbd5e1", anchor="w", padx=6, pady=4, font=("Segoe UI", 9))
        self.lbl_pub_stats.pack(fill="x", pady=(0, 4))

        self.txt_pub_log = scrolledtext.ScrolledText(f_pub, bg="#060b16", fg="#cbd5e1", font=("Consolas", 9), state="disabled")
        self.txt_pub_log.pack(fill="both", expand=True)

        # --- Column 2: Fast Subscriber ---
        self.txt_fast_log, self.lbl_fast_status, self.lbl_fast_stats, self.lbl_fast_topics, self.var_fast_id, self.var_fast_topic = self._build_sub_panel(
            cols, col_idx=1, title="Fast Subscriber (0 ms)", default_id="fast_sub_desktop", is_slow=False
        )

        # --- Column 3: Slow Subscriber ---
        self.txt_slow_log, self.lbl_slow_status, self.lbl_slow_stats, self.lbl_slow_topics, self.var_slow_id, self.var_slow_topic = self._build_sub_panel(
            cols, col_idx=2, title="Slow Subscriber (Throttle)", default_id="slow_sub_desktop", is_slow=True
        )

        self._configure_log_tags(self.txt_pub_log)
        self._configure_log_tags(self.txt_fast_log)
        self._configure_log_tags(self.txt_slow_log)

    def _build_sub_panel(self, parent, col_idx, title, default_id, is_slow):
        padx = (3, 3) if not is_slow else (6, 0)
        f = tk.Frame(parent, bg="#111827", padx=10, pady=10, highlightbackground="#2d3b52", highlightthickness=1)
        f.grid(row=0, column=col_idx, sticky="nsew", padx=padx)

        hdr = tk.Frame(f, bg="#111827")
        hdr.pack(fill="x")
        tk.Label(hdr, text=title, bg="#111827", fg="#f8fafc", font=("Segoe UI", 11, "bold")).pack(side="left")
        lbl_status = tk.Label(hdr, text="Disconnected", bg="#1e293b", fg="#94a3b8", padx=8, pady=2, font=("Segoe UI", 8, "bold"))
        lbl_status.pack(side="right")

        role = "slow" if is_slow else "fast"
        r1 = tk.Frame(f, bg="#111827")
        r1.pack(fill="x", pady=(8, 4))
        tk.Label(r1, text="ID:", bg="#111827", fg="#94a3b8").pack(side="left")
        var_id = tk.StringVar(value=default_id)
        tk.Entry(r1, textvariable=var_id, bg="#0f172a", fg="#fff", insertbackground="#fff", width=14).pack(side="left", fill="x", expand=True, padx=4)

        if is_slow:
            tk.Label(r1, text="Delay(ms):", bg="#111827", fg="#fbbf24").pack(side="left")
            self.var_slow_delay = tk.StringVar(value="150")
            ent_delay = tk.Entry(r1, textvariable=self.var_slow_delay, width=5, bg="#0f172a", fg="#fff")
            ent_delay.pack(side="left", padx=4)
            ent_delay.bind("<Return>", lambda _e: self._apply_slow_delay())

        tk.Button(r1, text="Connect", bg="#059669", fg="#fff", relief="flat", command=lambda: self.connect_one(role)).pack(side="left", padx=2)
        tk.Button(r1, text="Ngắt", bg="#dc2626", fg="#fff", relief="flat", command=lambda: self.disconnect_one(role)).pack(side="left")

        r2 = tk.Frame(f, bg="#111827")
        r2.pack(fill="x", pady=4)
        tk.Label(r2, text="Topic:", bg="#111827", fg="#94a3b8").pack(side="left")
        var_top = tk.StringVar(value="news/tech")
        tk.Entry(r2, textvariable=var_top, bg="#0f172a", fg="#fff", insertbackground="#fff").pack(side="left", fill="x", expand=True, padx=4)
        if is_slow:
            self.var_slow_small_buf = tk.BooleanVar(value=True)
            tk.Checkbutton(r2, text="4KB", variable=self.var_slow_small_buf, bg="#111827", fg="#fbbf24", selectcolor="#0f172a").pack(side="left")
        tk.Button(r2, text="Subscribe", bg="#3b82f6", fg="#fff", relief="flat", command=lambda: self.sub_topic(role)).pack(side="left", padx=2)
        tk.Button(r2, text="Unsub", bg="#475569", fg="#fff", relief="flat", command=lambda: self.unsub_topic(role)).pack(side="left")

        lbl_topics = tk.Label(f, text="Topics: (chưa đăng ký)", bg="#111827", fg="#93c5fd", anchor="w", font=("Segoe UI", 8))
        lbl_topics.pack(fill="x", pady=(0, 4))

        lbl_stats = tk.Label(f, text="Đã nhận: 0 | Drop: 0 | 0.0 KB", bg="#0f172a", fg="#34d399" if not is_slow else "#fbbf24", anchor="w", padx=6, pady=4, font=("Segoe UI", 9, "bold"))
        lbl_stats.pack(fill="x", pady=(0, 4))

        txt_log = scrolledtext.ScrolledText(f, bg="#060b16", fg="#cbd5e1", font=("Consolas", 9), state="disabled")
        txt_log.pack(fill="both", expand=True)
        return txt_log, lbl_status, lbl_stats, lbl_topics, var_id, var_top

    def _configure_log_tags(self, widget: "tk.Text"):
        widget.tag_config("DATA", foreground="#34d399")
        widget.tag_config("PUB", foreground="#60a5fa")
        widget.tag_config("ACK", foreground="#c084fc")
        widget.tag_config("INFO", foreground="#cbd5e1")
        widget.tag_config("WARN", foreground="#fbbf24")
        widget.tag_config("ERROR", foreground="#f87171")

    def _build_topics_tab(self):
        split = tk.Frame(self.tab_topics, bg="#0f172a")
        split.pack(fill="both", expand=True, pady=4)
        split.columnconfigure(0, weight=1)
        split.columnconfigure(1, weight=1)
        split.rowconfigure(0, weight=1)

        # Left: Topic List
        left = tk.Frame(split, bg="#111827", padx=10, pady=10, highlightbackground="#2d3b52", highlightthickness=1)
        left.grid(row=0, column=0, sticky="nsew", padx=(0, 6))
        lh = tk.Frame(left, bg="#111827")
        lh.pack(fill="x", pady=(0, 8))
        tk.Label(lh, text="Danh sách Topic (MSG_LIST_TOPICS)", bg="#111827", fg="#f8fafc", font=("Segoe UI", 11, "bold")).pack(side="left")
        tk.Button(lh, text="Làm mới", bg="#3b82f6", fg="#fff", relief="flat", command=self.refresh_topics).pack(side="right")

        self.tree_topics = ttk.Treeview(left, columns=("topic", "subs", "pubs"), show="headings")
        self.tree_topics.heading("topic", text="Tên Topic")
        self.tree_topics.heading("subs", text="Số Subscribers")
        self.tree_topics.heading("pubs", text="Tổng tin Publish")
        self.tree_topics.column("topic", width=250)
        self.tree_topics.column("subs", width=110, anchor="center")
        self.tree_topics.column("pubs", width=130, anchor="center")
        self.tree_topics.pack(fill="both", expand=True)

        # Right: Local Broker
        right = tk.Frame(split, bg="#111827", padx=10, pady=10, highlightbackground="#2d3b52", highlightthickness=1)
        right.grid(row=0, column=1, sticky="nsew", padx=(6, 0))
        rh = tk.Frame(right, bg="#111827")
        rh.pack(fill="x", pady=(0, 6))
        tk.Label(rh, text="Điều khiển Broker Cục bộ (./bin/server)", bg="#111827", fg="#f8fafc", font=("Segoe UI", 11, "bold")).pack(side="left")
        self.lbl_broker_status = tk.Label(rh, text="Stopped", bg="#1e293b", fg="#94a3b8", padx=8, pady=2, font=("Segoe UI", 8, "bold"))
        self.lbl_broker_status.pack(side="right")

        rb = tk.Frame(right, bg="#111827")
        rb.pack(fill="x", pady=(0, 6))
        tk.Button(rb, text="Khởi động ./bin/server", bg="#059669", fg="#fff", relief="flat", command=self.start_local_broker).pack(side="left", padx=(0, 6))
        tk.Button(rb, text="Dừng Server", bg="#dc2626", fg="#fff", relief="flat", command=self.stop_local_broker).pack(side="left")

        self.txt_broker_log = scrolledtext.ScrolledText(right, bg="#060b16", fg="#cbd5e1", font=("Consolas", 9), state="disabled")
        self.txt_broker_log.pack(fill="both", expand=True)

    def _build_lab_tab(self):
        split = tk.Frame(self.tab_lab, bg="#0f172a")
        split.pack(fill="both", expand=True, pady=4)
        split.columnconfigure(0, weight=1)
        split.columnconfigure(1, weight=1)
        split.rowconfigure(0, weight=1)

        # Left: Stress Benchmark
        left = tk.Frame(split, bg="#111827", padx=12, pady=10, highlightbackground="#2d3b52", highlightthickness=1)
        left.grid(row=0, column=0, sticky="nsew", padx=(0, 6))

        tk.Label(left, text="Kiểm thử Chịu tải Fan-out (Multi-Bot Stress Test)", bg="#111827", fg="#f8fafc", font=("Segoe UI", 11, "bold")).pack(anchor="w", pady=(0, 8))

        grid_cfg = tk.Frame(left, bg="#111827")
        grid_cfg.pack(fill="x")
        self.var_b_topic = tk.StringVar(value="load/gui")
        self.var_b_subs = tk.StringVar(value="30")
        self.var_b_pubs = tk.StringVar(value="5")
        self.var_b_msgs = tk.StringVar(value="100")
        self.var_b_delay = tk.StringVar(value="0")
        self.var_b_size = tk.StringVar(value="64")

        fields = [
            ("Topic:", self.var_b_topic, 0, 0),
            ("Payload (Bytes):", self.var_b_size, 0, 2),
            ("Subscriber Bots:", self.var_b_subs, 1, 0),
            ("Publisher Bots:", self.var_b_pubs, 1, 2),
            ("Tin / Publisher:", self.var_b_msgs, 2, 0),
            ("Pub Delay (ms):", self.var_b_delay, 2, 2),
        ]
        for label, var, r, c in fields:
            tk.Label(grid_cfg, text=label, bg="#111827", fg="#94a3b8").grid(row=r, column=c, sticky="w", pady=3, padx=(0, 6))
            tk.Entry(grid_cfg, textvariable=var, width=14, bg="#0f172a", fg="#fff", insertbackground="#fff").grid(row=r, column=c + 1, sticky="w", pady=3, padx=(0, 14))

        btns = tk.Frame(left, bg="#111827")
        btns.pack(fill="x", pady=8)
        tk.Button(btns, text="Chạy Stress Test", bg="#059669", fg="#fff", relief="flat", font=("Segoe UI", 9, "bold"), command=self.start_bench).pack(side="left", padx=(0, 6))
        tk.Button(btns, text="Dừng", bg="#dc2626", fg="#fff", relief="flat", command=self.benchmark.stop).pack(side="left", padx=(0, 12))
        tk.Button(btns, text="Preset Nhẹ (15k)", bg="#334155", fg="#fff", relief="flat", command=lambda: self._bench_preset("30", "5", "100", "0")).pack(side="left", padx=2)
        tk.Button(btns, text="Preset Nặng (1.8M)", bg="#334155", fg="#fff", relief="flat", command=lambda: self._bench_preset("200", "45", "200", "0")).pack(side="left", padx=2)

        self.pb_bench = ttk.Progressbar(left, maximum=100)
        self.pb_bench.pack(fill="x", pady=(4, 6))

        self.lbl_bench_info = tk.Label(
            left,
            text="Trạng thái: Sẵn sàng",
            bg="#060b16",
            fg="#34d399",
            font=("Consolas", 10),
            anchor="nw",
            justify="left",
            padx=10,
            pady=10,
            height=9,
        )
        self.lbl_bench_info.pack(fill="both", expand=True)

        # Right: Resilience Checks
        right = tk.Frame(split, bg="#111827", padx=12, pady=10, highlightbackground="#2d3b52", highlightthickness=1)
        right.grid(row=0, column=1, sticky="nsew", padx=(6, 0))

        rh = tk.Frame(right, bg="#111827")
        rh.pack(fill="x", pady=(0, 8))
        tk.Label(rh, text="Kiểm thử Chống Gói tin Lỗi (Malformed Resilience)", bg="#111827", fg="#f8fafc", font=("Segoe UI", 11, "bold")).pack(side="left")
        tk.Button(rh, text="Chạy 4 Kịch bản Tấn công", bg="#d97706", fg="#fff", relief="flat", font=("Segoe UI", 9, "bold"), command=self.run_resilience).pack(side="right")

        self.tree_res = ttk.Treeview(right, columns=("name", "status", "detail"), show="headings")
        self.tree_res.heading("name", text="Kịch bản kiểm thử")
        self.tree_res.heading("status", text="Trạng thái")
        self.tree_res.heading("detail", text="Phản hồi từ Server")
        self.tree_res.column("name", width=180)
        self.tree_res.column("status", width=80, anchor="center")
        self.tree_res.column("detail", width=320)
        self.tree_res.pack(fill="both", expand=True)

    # --- Actions ---
    def _hp(self):
        try:
            port = int(self.var_port.get().strip())
        except ValueError:
            port = 9000
        return self.var_host.get().strip() or "127.0.0.1", port

    def set_quick_topic(self, t):
        self.var_pub_topic.set(t)
        self.var_fast_topic.set(t)
        self.var_slow_topic.set(t)

    def _apply_slow_delay(self):
        try:
            self.slow.set_delay_ms(int(self.var_slow_delay.get()))
        except ValueError:
            pass

    def connect_one(self, role):
        host, port = self._hp()
        if role == "pub":
            threading.Thread(target=self.pub.connect, args=(host, port, self.var_pub_id.get()), daemon=True).start()
        elif role == "fast":
            def work():
                ok, _ = self.fast.connect(host, port, self.var_fast_id.get(), delay_ms=0)
                if ok and self.var_fast_topic.get().strip():
                    self.fast.subscribe(self.var_fast_topic.get().strip())
            threading.Thread(target=work, daemon=True).start()
        elif role == "slow":
            try:
                delay = int(self.var_slow_delay.get())
            except ValueError:
                delay = 150
            rcvbuf = 4096 if self.var_slow_small_buf.get() else 0
            def work():
                ok, _ = self.slow.connect(host, port, self.var_slow_id.get(), delay_ms=delay, rcvbuf_bytes=rcvbuf)
                if ok and self.var_slow_topic.get().strip():
                    self.slow.subscribe(self.var_slow_topic.get().strip())
            threading.Thread(target=work, daemon=True).start()

    def disconnect_one(self, role):
        sess = {"pub": self.pub, "fast": self.fast, "slow": self.slow}[role]
        threading.Thread(target=sess.disconnect, daemon=True).start()

    def connect_all(self):
        self.connect_one("pub")
        self.connect_one("fast")
        self.connect_one("slow")

    def disconnect_all(self):
        threading.Thread(target=lambda: (self.pub.disconnect(), self.fast.disconnect(), self.slow.disconnect()), daemon=True).start()

    def sub_topic(self, role):
        sess = self.fast if role == "fast" else self.slow
        top = (self.var_fast_topic if role == "fast" else self.var_slow_topic).get().strip()
        threading.Thread(target=sess.subscribe, args=(top,), daemon=True).start()

    def unsub_topic(self, role):
        sess = self.fast if role == "fast" else self.slow
        top = (self.var_fast_topic if role == "fast" else self.var_slow_topic).get().strip()
        threading.Thread(target=sess.unsubscribe, args=(top,), daemon=True).start()

    def preview_hex(self):
        try:
            raw = pack_frame(MSG_PUBLISH, self.var_pub_topic.get().strip(), self.txt_pub_payload.get("1.0", "end-1c"))
            hdr_hex = " ".join(f"{b:02X}" for b in raw[:FRAME_HEADER_SIZE])
            full_hex = " ".join(f"{b:02X}" for b in raw[:64])
            self.lbl_pub_hex.config(text=f"Header(12B): [{hdr_hex}] | Wire({len(raw)}B): {full_hex}")
        except Exception as exc:
            messagebox.showerror("Lỗi đóng gói Frame", str(exc))

    def publish_one(self):
        topic = self.var_pub_topic.get().strip()
        payload = self.txt_pub_payload.get("1.0", "end-1c")
        def work():
            ok, msg, raw = self.pub.publish(topic, payload)
            if raw:
                hdr_hex = " ".join(f"{b:02X}" for b in raw[:FRAME_HEADER_SIZE])
                full_hex = " ".join(f"{b:02X}" for b in raw[:64])
                self.root.after(0, lambda: self.lbl_pub_hex.config(text=f"Header(12B): [{hdr_hex}] | Sent({len(raw)}B): {full_hex}"))
            if not ok:
                self.root.after(0, lambda: messagebox.showwarning("Publish thất bại", msg))
        threading.Thread(target=work, daemon=True).start()

    def publish_burst(self):
        if self._burst_running:
            return
        try:
            count = max(1, min(10000, int(self.var_burst_count.get())))
            delay_ms = max(0, min(5000, int(self.var_burst_delay.get())))
        except ValueError:
            messagebox.showerror("Lỗi tham số", "Số tin và Delay phải là số nguyên.")
            return
        topic = self.var_pub_topic.get().strip()
        self._burst_running = True
        def work():
            try:
                for i in range(1, count + 1):
                    if not self.pub.connected:
                        break
                    ok, _, _ = self.pub.publish(topic, f"Burst [seq={i}] ts={int(time.time())} - IT4062 SlowSub Check")
                    if not ok:
                        break
                    if delay_ms > 0:
                        time.sleep(delay_ms / 1000.0)
            finally:
                self._burst_running = False
        threading.Thread(target=work, daemon=True).start()

    def do_ping(self):
        def work():
            ok, rtt, msg = self.pub.ping()
            self.root.after(
                0,
                lambda: self.lbl_rtt.config(
                    text=f"RTT: {rtt:.2f} ms" if ok else "Ping Fail",
                    fg="#34d399" if ok else "#f87171",
                ),
            )
            if not ok:
                self.root.after(0, lambda: messagebox.showwarning("Ping thất bại", msg))
        threading.Thread(target=work, daemon=True).start()

    def refresh_topics(self):
        def work():
            ok, items, msg = self.pub.list_topics()
            def update():
                if not ok:
                    messagebox.showwarning("Lỗi", msg or "Publisher cần kết nối trước.")
                    return
                for row in self.tree_topics.get_children():
                    self.tree_topics.delete(row)
                for item in items:
                    self.tree_topics.insert("", "end", values=(item["topic"], item["subscribers"], item["published"]))
            self.root.after(0, update)
        threading.Thread(target=work, daemon=True).start()

    def start_local_broker(self):
        _, port = self._hp()
        ok, msg = self.local_broker.start(port=port)
        if not ok:
            messagebox.showinfo("Thông báo Broker Cục bộ", msg)

    def stop_local_broker(self):
        ok, msg = self.local_broker.stop()
        if not ok:
            messagebox.showinfo("Thông báo", msg)

    def _bench_preset(self, s, p, m, d):
        self.var_b_subs.set(s)
        self.var_b_pubs.set(p)
        self.var_b_msgs.set(m)
        self.var_b_delay.set(d)

    def start_bench(self):
        host, port = self._hp()
        try:
            ok, msg = self.benchmark.start(
                host=host,
                port=port,
                topic=self.var_b_topic.get(),
                subs=int(self.var_b_subs.get()),
                pubs=int(self.var_b_pubs.get()),
                msgs_per_pub=int(self.var_b_msgs.get()),
                pub_delay_ms=int(self.var_b_delay.get()),
                payload_size=int(self.var_b_size.get()),
            )
            if not ok:
                messagebox.showwarning("Benchmark", msg)
        except ValueError:
            messagebox.showerror("Lỗi tham số", "Kiểm tra lại các giá trị số của Benchmark.")

    def run_resilience(self):
        host, port = self._hp()
        def work():
            res = run_resilience_checks(host, port)
            def update():
                for row in self.tree_res.get_children():
                    self.tree_res.delete(row)
                for item in res:
                    self.tree_res.insert("", "end", values=(item["name"], "PASSED" if item["passed"] else "FAILED", item["detail"]))
            self.root.after(0, update)
        threading.Thread(target=work, daemon=True).start()

    # --- UI Poll ---
    def _flush_logs(self, role_key: str, widget: "tk.Text", logs: list):
        last_id = self._last_log_id[role_key]
        new_items = [x for x in logs if x["id"] > last_id]
        if not new_items:
            return
        widget.config(state="normal")
        for item in new_items:
            line = f"[{item['time']}] " + (f"[{item['topic']}] " if item["topic"] else "") + f"{item['message']}\n"
            widget.insert("end", line, item["level"])
            self._last_log_id[role_key] = item["id"]
        # Trim old lines if very large
        if int(widget.index("end-1c").split(".")[0]) > 400:
            widget.delete("1.0", "150.0")
        widget.see("end")
        widget.config(state="disabled")

    def _poll_ui(self):
        pub = self.pub.snapshot()
        fast = self.fast.snapshot()
        slow = self.slow.snapshot()

        self.lbl_pub_status.config(
            text=f"Connected ({pub['client_id']})" if pub["connected"] else "Disconnected",
            fg="#34d399" if pub["connected"] else "#94a3b8",
        )
        self.lbl_pub_stats.config(text=f"Đã gửi: {pub['msgs_sent']} | ACK: {pub['last_ack'] or '--'}")
        self._flush_logs("pub", self.txt_pub_log, pub["logs"])

        self.lbl_fast_status.config(
            text=f"Connected ({fast['client_id']})" if fast["connected"] else "Disconnected",
            fg="#34d399" if fast["connected"] else "#94a3b8",
        )
        self.lbl_fast_topics.config(text="Topics: " + (", ".join(fast["topics"]) if fast["topics"] else "(chưa đăng ký)"))
        self.lbl_fast_stats.config(text=f"Đã nhận: {fast['msgs_received']} | Drop: {fast['estimated_drops']} | {fast['bytes_received']/1024:.1f} KB")
        self._flush_logs("fast", self.txt_fast_log, fast["logs"])

        self.lbl_slow_status.config(
            text=f"Connected ({slow['delay_ms']}ms)" if slow["connected"] else "Disconnected",
            fg="#fbbf24" if slow["connected"] else "#94a3b8",
        )
        self.lbl_slow_topics.config(text="Topics: " + (", ".join(slow["topics"]) if slow["topics"] else "(chưa đăng ký)"))
        self.lbl_slow_stats.config(text=f"Đã nhận: {slow['msgs_received']} | Drop: {slow['estimated_drops']} | {slow['bytes_received']/1024:.1f} KB")
        self._flush_logs("slow", self.txt_slow_log, slow["logs"])

        # Compare bars
        base = max(pub["msgs_sent"], fast["msgs_received"], 1)
        f_pct = min(100.0, (fast["msgs_received"] / base) * 100.0) if (pub["msgs_sent"] or fast["msgs_received"]) else 0.0
        s_pct = min(100.0, (slow["msgs_received"] / base) * 100.0) if (pub["msgs_sent"] or slow["msgs_received"]) else 0.0
        self.pb_fast["value"] = f_pct
        self.pb_slow["value"] = s_pct
        self.lbl_fast_bar.config(text=f"Fast Sub (0 ms): {fast['msgs_received']} / {pub['msgs_sent']} ({f_pct:.1f}%)")
        self.lbl_slow_bar.config(text=f"Slow Sub: {slow['msgs_received']} / {pub['msgs_sent']} ({s_pct:.1f}%) | Drop phát hiện: {slow['estimated_drops']}")

        # Local broker
        lb = self.local_broker.snapshot()
        if not lb["supported"]:
            self.lbl_broker_status.config(text="Remote Mode (Chạy Linux Server ở VM/VPS)", fg="#94a3b8")
        elif lb["running"]:
            self.lbl_broker_status.config(text="Server Running", fg="#34d399")
        else:
            self.lbl_broker_status.config(text="Stopped", fg="#f87171")
        if len(lb["logs"]) != self._last_broker_log_len:
            self.txt_broker_log.config(state="normal")
            self.txt_broker_log.delete("1.0", "end")
            self.txt_broker_log.insert("end", "\n".join(lb["logs"]))
            self.txt_broker_log.see("end")
            self.txt_broker_log.config(state="disabled")
            self._last_broker_log_len = len(lb["logs"])

        # Benchmark
        bm = self.benchmark.snapshot()
        self.pb_bench["value"] = min(100.0, float(bm["delivery_pct"]))
        self.lbl_bench_info.config(
            text=(
                f"Trạng thái   : {bm['phase']} ({bm['elapsed_sec']}s)\n"
                f"Bots kết nối : {bm['connected_subs']}/{bm['subs']} Subs | {bm['connected_pubs']}/{bm['pubs']} Pubs\n"
                f"Publish      : {bm['published']:,} / {bm['expected_publishes']:,} ({bm['pub_rate']} msg/s)\n"
                f"Fan-out Nhận : {bm['delivered']:,} / {bm['expected_deliveries']:,} ({bm['delivery_pct']}%)\n"
                f"Thông lượng  : {bm['deliv_rate']} deliveries/s ({bm['bandwidth_mb_s']} MB/s)\n"
                f"Số lỗi       : {bm['errors']}\n"
                f"{bm['summary']}"
            )
        )

        self.root.after(250, self._poll_ui)

    def on_close(self):
        self.benchmark.stop()
        self.pub.disconnect()
        self.fast.disconnect()
        self.slow.disconnect()
        self.local_broker.stop()
        self.root.destroy()


def main():
    if not HAS_TK:
        print("[WARN] Khong tim thay module 'tkinter' tren he thong nay (tren Ubuntu hay chay: sudo apt install python3-tk).")
        print("[INFO] Tu dong chuyen sang khoi chay Web Dashboard GUI tai http://127.0.0.1:8080 ...")
        import web_gui
        web_gui.main()
        return

    root = tk.Tk()
    PubSubDesktopApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()
