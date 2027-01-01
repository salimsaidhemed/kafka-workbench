#!/usr/bin/env python3
"""Kafka Workbench — local producer and consumer GUI for learning."""
from __future__ import annotations

import datetime as dt
import json
import os
import pathlib
import queue
import subprocess
import sys
import threading
import time
import uuid
import tkinter as tk
from tkinter import ttk, filedialog, messagebox
from typing import Callable, Any

from kafka_client import (Connection, Security, ConsumerOptions, ProducerSession, ConsumerSession,
    Record, ValidationError, AUTO_PARTITION, ALL_PARTITIONS, OFFSET_EARLIEST, OFFSET_LATEST,
    OFFSET_SPECIFIC, validate_topic, validate_bootstrap, parse_partition, encode_message, fetch_metadata)

APP_NAME = "Kafka Workbench"
from version import APP_VERSION
from branding import ICON_PNG_BASE64
from runtime import instance_command
BG = "#eef3f1"
PAPER = "#ffffff"
INK = "#18372e"
MUTED = "#526c61"
ACCENT = "#267459"
DARK = "#163e34"
LINE = "#cbdcd3"
DISPLAY_LIMIT = 500


def short(value: str, length: int) -> str:
    value = value.replace("\n", " ↵ ").replace("\r", "")
    return value if len(value) <= length else value[:length-1]+"…"


def style_app(root: tk.Tk) -> None:
    style = ttk.Style(root)
    if "clam" in style.theme_names():
        style.theme_use("clam")
    root.configure(bg=BG)
    root.option_add("*Font", "TkDefaultFont")
    style.configure("TFrame", background=BG)
    style.configure("Surface.TFrame", background=PAPER)
    style.configure("TLabel", background=BG, foreground=INK, font=("TkDefaultFont", 10))
    style.configure("Surface.TLabel", background=PAPER, foreground=INK)
    style.configure("Muted.TLabel", background=PAPER, foreground=MUTED, font=("TkDefaultFont", 9))
    style.configure("Heading.TLabel", background=PAPER, foreground=INK, font=("TkDefaultFont", 12, "bold"))
    style.configure("Field.TLabel", background=PAPER, foreground=INK, font=("TkDefaultFont", 10, "bold"))
    style.configure("TButton", padding=(11, 6), font=("TkDefaultFont", 10))
    style.configure("Accent.TButton", background=ACCENT, foreground="#ffffff", bordercolor=ACCENT, padding=(12, 8), font=("TkDefaultFont", 10, "bold"))
    style.map("Accent.TButton", background=[("disabled", "#c1d5ca"), ("active", "#1c5e46")], foreground=[("disabled", "#647c70"), ("active", "white")])
    style.configure("TEntry", padding=6, fieldbackground="#ffffff", bordercolor=LINE)
    style.configure("TCombobox", padding=5, fieldbackground="#ffffff", arrowcolor=INK, bordercolor=LINE)
    style.configure("TRadiobutton", background=PAPER, foreground=INK)
    style.configure("TCheckbutton", background=PAPER, foreground=INK)
    style.configure("Treeview", background=PAPER, fieldbackground=PAPER, foreground=INK, rowheight=27, bordercolor=LINE, font=("TkDefaultFont", 10))
    style.configure("Treeview.Heading", background="#e4eee8", foreground=INK, padding=6, font=("TkDefaultFont", 9, "bold"))
    style.map("Treeview", background=[("selected", "#c6ead8")], foreground=[("selected", INK)])
    style.map("Treeview.Heading", background=[("active", "#d8e9de")])


class SecurityDialog(tk.Toplevel):
    def __init__(self, parent: "Workbench", security: Security):
        super().__init__(parent.root)
        self.parent = parent
        self.title("Connection security")
        self.transient(parent.root)
        self.resizable(True, False)
        self.configure(bg=PAPER)
        self.vars = {key: tk.StringVar(value=getattr(security, key)) for key in (
            "protocol", "mechanism", "username", "password", "ca", "certificate", "private_key", "key_password")}
        p = ttk.Frame(self, padding=20, style="Surface.TFrame")
        p.pack(fill="both", expand=True)
        p.columnconfigure(1, weight=1)
        ttk.Label(p, text="Broker security", style="Heading.TLabel").grid(row=0, column=0, columnspan=3, sticky="w", pady=(0,8))
        ttk.Label(p, text="Use PLAINTEXT for localhost only. TLS keeps certificate and hostname verification enabled. Credentials stay in this process.", style="Muted.TLabel", wraplength=500).grid(row=1, column=0, columnspan=3, sticky="w", pady=(0,15))
        fields = [("protocol", "Protocol"), ("mechanism", "SASL mechanism"), ("username", "Username"), ("password", "Password"), ("ca", "CA certificate (optional)"), ("certificate", "Client certificate (optional)"), ("private_key", "Client private key (optional)"), ("key_password", "Key password (optional)")]
        for row, (name, label) in enumerate(fields, 2):
            ttk.Label(p, text=label, style="Surface.TLabel").grid(row=row, column=0, sticky="w", padx=(0,12), pady=5)
            if name == "protocol":
                field = ttk.Combobox(p, textvariable=self.vars[name], values=("PLAINTEXT","SSL","SASL_SSL"), state="readonly", width=24)
            elif name == "mechanism":
                field = ttk.Combobox(p, textvariable=self.vars[name], values=("PLAIN","SCRAM-SHA-256","SCRAM-SHA-512"), state="readonly", width=24)
            else:
                field = ttk.Entry(p, textvariable=self.vars[name], show="*" if name in {"password", "key_password"} else "", width=32)
            field.grid(row=row, column=1, sticky="ew", pady=5)
            if name in {"ca", "certificate", "private_key"}:
                ttk.Button(p, text="Browse", command=lambda n=name: self.choose(n)).grid(row=row, column=2, padx=(5,0), pady=5)
        buttons = ttk.Frame(p, style="Surface.TFrame")
        buttons.grid(row=11,column=0,columnspan=3,sticky="e",pady=(15,0))
        ttk.Button(buttons,text="Cancel",command=self.destroy).pack(side="left",padx=5)
        ttk.Button(buttons,text="Apply",style="Accent.TButton",command=self.apply).pack(side="left")
        self.bind("<Escape>", lambda _: self.destroy())
        self.protocol("WM_DELETE_WINDOW", self.destroy)
        self.update_idletasks()
        self.geometry(f"+{max(0,parent.root.winfo_rootx()+70)}+{max(0,parent.root.winfo_rooty()+65)}")
        self.wait_visibility()
        self.grab_set()

    def choose(self, name):
        path = filedialog.askopenfilename(parent=self, title="Select certificate or key file")
        if path:
            self.vars[name].set(path)

    def apply(self):
        value = Security(**{k:v.get() for k,v in self.vars.items()})
        try:
            value.to_config()
            if value.protocol != "PLAINTEXT":
                for name in (value.ca, value.certificate, value.private_key):
                    if name and not pathlib.Path(name).is_file():
                        raise ValidationError("A selected TLS file does not exist.")
        except Exception as exc:
            messagebox.showerror("Connection security", value.redact(exc), parent=self)
            return
        self.parent.security = value
        self.parent.sec_label.set(value.protocol)
        self.parent.invalidate_metadata()
        self.destroy()


class Workbench:
    def __init__(self, root: tk.Tk):
        self.root = root
        self.instance = uuid.uuid4().hex[:6]
        root.title(f"{APP_NAME} {APP_VERSION} · {self.instance}")
        width = min(1240, max(400, root.winfo_screenwidth()-40))
        height = min(820, max(360, root.winfo_screenheight()-90))
        root.geometry(f"{width}x{height}")
        root.minsize(min(890, width), min(520, height))
        style_app(root)
        self.app_icon=tk.PhotoImage(master=root,data=ICON_PNG_BASE64)
        root.iconphoto(True,self.app_icon)
        self.events: queue.Queue = queue.Queue(maxsize=600)
        self.shutdown = threading.Event()
        self.stop_event: threading.Event | None = None
        self.worker: threading.Thread | None = None
        self.busy = ""
        self.security = Security()
        self.producer = ProducerSession()
        self.consumer = ConsumerSession()
        self.metadata: dict[str, list[int]] = {}
        self.records: dict[str, Record] = {}
        self.record_seq = 0
        self.sent = 0
        self.received = 0
        self.selected = None
        self.closing = False
        self._building = True
        self.mode = tk.StringVar(value="Producer")
        self.bootstrap = tk.StringVar(value="localhost:9092")
        self.topic = tk.StringVar(value="infra.events")
        self.partition = tk.StringVar(value=AUTO_PARTITION)
        self.group = tk.StringVar(value=f"learning-{self.instance}")
        self.offset = tk.StringVar(value=OFFSET_EARLIEST)
        self.specific = tk.StringVar(value="0")
        self.commit = tk.BooleanVar(value=False)
        self.key = tk.StringVar(value="api")
        self.json_mode = tk.BooleanVar(value=True)
        self.pretty = tk.BooleanVar(value=True)
        self.sec_label = tk.StringVar(value="PLAINTEXT")
        self.status = tk.StringVar(value="Ready · enter your cluster bootstrap address or use localhost:9092")
        self.assignment = tk.StringVar(value="Not reading")
        self.count_label = tk.StringVar(value="0 sent   ·   0 received")
        self.metadata_label = tk.StringVar(value="Topics not loaded · enter a topic or load metadata")
        self.detail_title = tk.StringVar(value="Select a message to inspect its key and payload")
        self.lockable = []
        self._build()
        self._build_menu()
        self._building = False
        self.bootstrap.trace_add("write", lambda *_: self.invalidate_metadata())
        self.topic.trace_add("write", lambda *_: self.refresh_partition_choices())
        self.partition.trace_add("write", lambda *_: self.update_consumer_controls())
        self.offset.trace_add("write", lambda *_: self.update_consumer_controls())
        self.mode.trace_add("write", lambda *_: self.mode_changed())
        self.refresh_partition_choices()
        self.mode_changed()
        self.root.protocol("WM_DELETE_WINDOW", self.close)
        self.root.after(70, self.drain)

    def _build(self):
        r = self.root
        r.columnconfigure(0, weight=1)
        r.rowconfigure(2, weight=1)
        header = tk.Frame(r, bg=DARK, height=70)
        header.grid(row=0,column=0,sticky="ew")
        header.columnconfigure(1,weight=1)
        mark=tk.Label(header,image=self.app_icon,bg=DARK,borderwidth=0)
        mark.grid(row=0,column=0,padx=(12,8),pady=3)
        branding=tk.Frame(header,bg=DARK)
        branding.grid(row=0,column=1,sticky="w")
        tk.Label(branding,text=APP_NAME,bg=DARK,fg="#f0fff7",font=("TkDefaultFont",18,"bold")).pack(anchor="w")
        tk.Label(branding,text=f"Local Kafka client  ·  Instance {self.instance}",bg=DARK,fg="#b0d7c6",font=("TkDefaultFont",10)).pack(anchor="w",pady=(1,0))
        ttk.Button(header,text="+ New instance",command=self.new_instance).grid(row=0,column=2,padx=18,pady=16)
        connection=ttk.Frame(r,style="Surface.TFrame",padding=(17,12))
        connection.grid(row=1,column=0,sticky="ew",padx=13,pady=(12,10))
        connection.columnconfigure(1,weight=1)
        ttk.Label(connection,text="Bootstrap server(s)",style="Field.TLabel").grid(row=0,column=0,sticky="w",padx=(0,9))
        self.bootstrap_entry=ttk.Entry(connection,textvariable=self.bootstrap)
        self.bootstrap_entry.grid(row=0,column=1,sticky="ew",padx=(0,9))
        self.security_btn=ttk.Button(connection,textvariable=self.sec_label,command=lambda: SecurityDialog(self,self.security))
        self.security_btn.grid(row=0,column=2,padx=(0,8))
        self.load_btn=ttk.Button(connection,text="Load topics",style="Accent.TButton",command=self.load_topics)
        self.load_btn.grid(row=0,column=3,sticky="e")
        ttk.Label(connection,textvariable=self.metadata_label,style="Muted.TLabel").grid(row=1,column=0,columnspan=4,sticky="w",pady=(6,0))
        self.lockable.extend([self.bootstrap_entry,self.security_btn,self.load_btn])
        body=ttk.Frame(r)
        body.grid(row=2,column=0,sticky="nsew",padx=13,pady=(0,10))
        body.columnconfigure(0,minsize=340,weight=0)
        body.columnconfigure(1,weight=1)
        body.rowconfigure(0,weight=1)
        # Session settings live at their natural height in a canvas; the
        # viewport scrolls rather than collapsing the message editor.
        sidebar=ttk.Frame(body,style="Surface.TFrame")
        sidebar.grid(row=0,column=0,sticky="nsew",padx=(0,10))
        sidebar.columnconfigure(0,weight=1);sidebar.rowconfigure(0,weight=1)
        self.session_canvas=tk.Canvas(sidebar,bg=PAPER,highlightthickness=0,borderwidth=0,
                                      width=365,height=360,yscrollincrement=18)
        self.session_canvas.grid(row=0,column=0,sticky="nsew")
        session_scroll=ttk.Scrollbar(sidebar,orient="vertical",command=self.session_canvas.yview)
        session_scroll.grid(row=0,column=1,sticky="ns")
        self.session_canvas.configure(yscrollcommand=session_scroll.set)
        left=ttk.Frame(self.session_canvas,style="Surface.TFrame",padding=(16,14,12,16))
        self.session_content=left
        self.session_item=self.session_canvas.create_window(0,0,anchor="nw",window=left)
        left.columnconfigure(0,weight=1)
        left.bind("<Configure>",self._update_session_scroll,add="+")
        self.session_canvas.bind("<Configure>",self._resize_session,add="+")
        ttk.Label(left,text="Session",style="Heading.TLabel").grid(row=0,column=0,sticky="w",pady=(0,8))
        modes=ttk.Frame(left,style="Surface.TFrame")
        modes.grid(row=1,column=0,sticky="ew",pady=(0,10))
        for mode in ("Producer","Consumer"):
            b=ttk.Radiobutton(modes,text=mode,variable=self.mode,value=mode)
            b.pack(side="left",anchor="w",padx=(0,19))
            self.lockable.append(b)
        ttk.Label(left,text="Topic",style="Field.TLabel").grid(row=2,column=0,sticky="w")
        self.topic_box=ttk.Combobox(left,textvariable=self.topic,width=29)
        self.topic_box.grid(row=3,column=0,sticky="ew",pady=(4,9))
        ttk.Label(left,text="Partition",style="Field.TLabel").grid(row=4,column=0,sticky="w")
        self.partition_box=ttk.Combobox(left,textvariable=self.partition,width=29)
        self.partition_box.grid(row=5,column=0,sticky="ew",pady=(4,4))
        self.partition_hint=ttk.Label(left,text="",style="Muted.TLabel",wraplength=306,justify="left")
        self.partition_hint.grid(row=6,column=0,sticky="w",pady=(0,12))
        self.lockable.extend([self.topic_box,self.partition_box])
        self.producer_panel=ttk.Frame(left,style="Surface.TFrame")
        self.producer_panel.grid(row=7,column=0,sticky="nsew")
        self.producer_panel.columnconfigure(0,weight=1)
        ttk.Label(self.producer_panel,text="Message key (optional)",style="Field.TLabel").grid(row=0,column=0,sticky="w")
        self.key_entry=ttk.Entry(self.producer_panel,textvariable=self.key)
        self.key_entry.grid(row=1,column=0,sticky="ew",pady=(4,10))
        ttk.Label(self.producer_panel,text="Message value",style="Field.TLabel").grid(row=2,column=0,sticky="w")
        checks=ttk.Frame(self.producer_panel,style="Surface.TFrame")
        checks.grid(row=3,column=0,sticky="ew",pady=(3,5));checks.columnconfigure(1,weight=1)
        self.validate_box=ttk.Checkbutton(checks,text="Validate JSON",variable=self.json_mode)
        self.validate_box.grid(row=0,column=0,sticky="w")
        self.sample_btn=ttk.Button(checks,text="Example",command=self.sample)
        self.sample_btn.grid(row=0,column=1,sticky="e")
        editor_frame=ttk.Frame(self.producer_panel,style="Surface.TFrame")
        editor_frame.grid(row=4,column=0,sticky="ew",pady=(0,6))
        editor_frame.columnconfigure(0,weight=1)
        self.payload=tk.Text(editor_frame,height=8,width=25,wrap="word",font=("TkFixedFont",10),
                             bg="#f9fcfa",fg=INK,insertbackground=INK,relief="solid",borderwidth=1,
                             highlightthickness=1,highlightbackground=LINE,highlightcolor=ACCENT,
                             padx=8,pady=8,undo=True)
        self.payload.grid(row=0,column=0,sticky="nsew")
        editor_scroll=ttk.Scrollbar(editor_frame,orient="vertical",command=self.payload.yview)
        editor_scroll.grid(row=0,column=1,sticky="ns")
        self.payload.configure(yscrollcommand=editor_scroll.set)
        self.sample()
        ttk.Label(self.producer_panel,text="Enter your message here. Uncheck Validate JSON for plain text.",
                  style="Muted.TLabel",wraplength=300).grid(row=5,column=0,sticky="w",pady=(0,4))
        self.lockable.extend([self.key_entry,self.validate_box,self.sample_btn,self.payload])
        self.consumer_panel=ttk.Frame(left,style="Surface.TFrame")
        self.consumer_panel.grid(row=7,column=0,sticky="nsew")
        self.consumer_panel.columnconfigure(0,weight=1)
        ttk.Label(self.consumer_panel,text="Group ID (when reading all partitions)",style="Field.TLabel",wraplength=302).grid(row=0,column=0,sticky="w")
        self.group_entry=ttk.Entry(self.consumer_panel,textvariable=self.group)
        self.group_entry.grid(row=1,column=0,sticky="ew",pady=(4,10))
        ttk.Label(self.consumer_panel,text="Starting position",style="Field.TLabel").grid(row=2,column=0,sticky="w")
        self.offset_box=ttk.Combobox(self.consumer_panel,textvariable=self.offset,state="readonly",width=29)
        self.offset_box.grid(row=3,column=0,sticky="ew",pady=(4,5))
        self.offset_hint=ttk.Label(self.consumer_panel,text="",style="Muted.TLabel",wraplength=300,justify="left")
        self.offset_hint.grid(row=4,column=0,sticky="w",pady=(0,7))
        self.offset_number=ttk.Entry(self.consumer_panel,textvariable=self.specific)
        self.offset_number.grid(row=5,column=0,sticky="ew",pady=(0,8))
        self.commit_box=ttk.Checkbutton(self.consumer_panel,text="Commit received group offsets",variable=self.commit)
        self.commit_box.grid(row=6,column=0,sticky="w",pady=(2,6))
        ttk.Label(self.consumer_panel,text="Unchecked = no offset writes. Only enable commits for your own disposable group.",style="Muted.TLabel",wraplength=300).grid(row=7,column=0,sticky="w",pady=(0,9))
        ttk.Label(self.consumer_panel,textvariable=self.assignment,style="Muted.TLabel",wraplength=300,justify="left").grid(row=8,column=0,sticky="w",pady=(9,0))
        self.lockable.extend([self.group_entry,self.offset_box,self.offset_number,self.commit_box])
        # Action buttons stay outside the scrolling content, so they are
        # reachable even when desktop scaling/short windows hide the editor.
        footer=ttk.Frame(sidebar,style="Surface.TFrame",padding=(12,8))
        footer.grid(row=1,column=0,columnspan=2,sticky="ew")
        footer.columnconfigure(0,weight=1)
        self.producer_actions=ttk.Frame(footer,style="Surface.TFrame")
        self.producer_actions.grid(row=0,column=0,sticky="ew")
        self.producer_actions.columnconfigure(0,weight=1)
        self.edit_btn=ttk.Button(self.producer_actions,text="Edit message…",command=self.edit_message)
        self.edit_btn.grid(row=0,column=0,sticky="ew",pady=(0,6))
        self.send_btn=ttk.Button(self.producer_actions,text="Send message",style="Accent.TButton",command=self.send)
        self.send_btn.grid(row=1,column=0,sticky="ew")
        self.consumer_actions=ttk.Frame(footer,style="Surface.TFrame")
        self.consumer_actions.grid(row=0,column=0,sticky="ew")
        self.consumer_actions.columnconfigure(0,weight=1);self.consumer_actions.columnconfigure(1,weight=1)
        self.start_btn=ttk.Button(self.consumer_actions,text="Start consumer",style="Accent.TButton",command=self.start_consumer)
        self.start_btn.grid(row=0,column=0,sticky="ew",padx=(0,5))
        self.stop_btn=ttk.Button(self.consumer_actions,text="Stop",command=self.stop_consumer,state="disabled")
        self.stop_btn.grid(row=0,column=1,sticky="ew")
        self.lockable.extend([self.edit_btn,self.send_btn,self.start_btn])
        self._bind_session_scroll(left)
        self.session_canvas.bind("<MouseWheel>",self._scroll_session,add="+")
        if self.root.tk.call("tk","windowingsystem")=="x11":
            self.session_canvas.bind("<Button-4>",self._scroll_session,add="+")
            self.session_canvas.bind("<Button-5>",self._scroll_session,add="+")
        # Right: record stream and selected-record inspector.
        right=ttk.Frame(body,style="Surface.TFrame",padding=16);right.grid(row=0,column=1,sticky="nsew");right.columnconfigure(0,weight=1);right.rowconfigure(1,weight=3);right.rowconfigure(4,weight=2)
        topline=ttk.Frame(right,style="Surface.TFrame");topline.grid(row=0,column=0,sticky="ew",pady=(0,9));topline.columnconfigure(1,weight=1)
        ttk.Label(topline,text="Event stream",style="Heading.TLabel").grid(row=0,column=0,sticky="w",padx=(0,12))
        ttk.Label(topline,textvariable=self.count_label,style="Muted.TLabel").grid(row=0,column=1,sticky="w")
        ttk.Button(topline,text="Clear display",command=self.clear_records).grid(row=0,column=2,sticky="e")
        treeframe=ttk.Frame(right,style="Surface.TFrame");treeframe.grid(row=1,column=0,sticky="nsew");treeframe.columnconfigure(0,weight=1);treeframe.rowconfigure(0,weight=1)
        cols=[("time","Time",76),("direction","Type",70),("topic","Topic",110),("partition","Partition",75),("offset","Offset",85),("key","Key",105),("value","Message",225),("status","Result",155)]
        self.tree=ttk.Treeview(treeframe,columns=[c[0] for c in cols],show="headings",selectmode="browse",height=9)
        for name,label,width in cols:
            self.tree.heading(name,text=label);self.tree.column(name,width=width,minwidth=47,stretch=name in {"topic","value","status"},anchor="e" if name in {"partition","offset"} else "w")
        self.tree.grid(row=0,column=0,sticky="nsew")
        sy=ttk.Scrollbar(treeframe,orient="vertical",command=self.tree.yview);sy.grid(row=0,column=1,sticky="ns")
        sx=ttk.Scrollbar(treeframe,orient="horizontal",command=self.tree.xview);sx.grid(row=1,column=0,sticky="ew")
        self.tree.configure(yscrollcommand=sy.set,xscrollcommand=sx.set)
        self.tree.tag_configure("sent",foreground="#256e53")
        self.tree.tag_configure("received",foreground="#315b91")
        self.tree.bind("<<TreeviewSelect>>",self.inspect_selected)
        ttk.Label(right,text="Only the latest 500 display rows are kept locally; this does not change Kafka retention or offsets.",style="Muted.TLabel",wraplength=680).grid(row=2,column=0,sticky="w",pady=(6,11))
        detail_head=ttk.Frame(right,style="Surface.TFrame");detail_head.grid(row=3,column=0,sticky="ew",pady=(0,6));detail_head.columnconfigure(1,weight=1)
        ttk.Label(detail_head,text="Message inspector",style="Heading.TLabel").grid(row=0,column=0,sticky="w")
        ttk.Checkbutton(detail_head,text="Pretty JSON",variable=self.pretty,command=self.render_inspector).grid(row=0,column=1,sticky="e",padx=8)
        ttk.Button(detail_head,text="Copy payload",command=self.copy_payload).grid(row=0,column=2,sticky="e")
        df=ttk.Frame(right,style="Surface.TFrame");df.grid(row=4,column=0,sticky="nsew");df.rowconfigure(1,weight=1);df.columnconfigure(0,weight=1)
        ttk.Label(df,textvariable=self.detail_title,style="Muted.TLabel",wraplength=650).grid(row=0,column=0,sticky="w",pady=(0,6))
        self.inspector=tk.Text(df,height=7,width=45,wrap="word",font=("TkFixedFont",10),bg="#f9fcfa",fg=INK,relief="solid",borderwidth=1,padx=10,pady=8,highlightthickness=0,state="disabled")
        self.inspector.grid(row=1,column=0,sticky="nsew")
        ds=ttk.Scrollbar(df,orient="vertical",command=self.inspector.yview);ds.grid(row=1,column=1,sticky="ns");self.inspector.configure(yscrollcommand=ds.set)
        status_frame=ttk.Frame(r,padding=(14,6))
        status_frame.grid(row=3,column=0,sticky="ew");status_frame.columnconfigure(0,weight=1)
        ttk.Label(status_frame,textvariable=self.status,wraplength=630,style="TLabel").grid(row=0,column=0,sticky="w")
        ttk.Label(status_frame,text="Local client · no background uploads",foreground=MUTED).grid(row=0,column=1,sticky="e",padx=(8,0))

    def _build_menu(self):
        menu=tk.Menu(self.root)
        mac=self.root.tk.call("tk","windowingsystem")=="aqua"
        key="Command" if mac else "Control"
        label="Cmd" if mac else "Ctrl"
        session=tk.Menu(menu,tearoff=False)
        session.add_command(label="New instance",accelerator=f"{label}+N",command=self.new_instance)
        session.add_command(label="Edit message…",accelerator=f"{label}+Shift+E",command=self.edit_message)
        session.add_separator()
        session.add_command(label="Close window",accelerator=f"{label}+W",command=self.close)
        menu.add_cascade(label="File",menu=session)
        help_menu=tk.Menu(menu,tearoff=False)
        help_menu.add_command(label="About Kafka Workbench",command=lambda:messagebox.showinfo(
            "Kafka Workbench",f"Kafka Workbench {APP_VERSION}\nLocal Kafka learning client",parent=self.root))
        menu.add_cascade(label="Help",menu=help_menu)
        self.root.configure(menu=menu)
        self.menu=menu
        # No keyboard action sends messages or commits offsets implicitly.
        self.root.bind(f"<{key}-n>",lambda event:(self.new_instance(),"break")[1])
        self.root.bind(f"<{key}-Shift-E>",lambda event:(self.edit_message(),"break")[1])
        self.root.bind(f"<{key}-w>",lambda event:(self.close(),"break")[1])

    def _resize_session(self, event):
        # Constrain width only, never height. The child keeps its natural size.
        self.session_canvas.itemconfigure(self.session_item,width=max(1,event.width))
        self._update_session_scroll()

    def _update_session_scroll(self, event=None):
        box=self.session_canvas.bbox(self.session_item)
        if box:
            # Include at least the viewport, preventing blank space when the
            # active mode is shorter than the canvas.
            self.session_canvas.configure(scrollregion=(0,0,max(box[2],self.session_canvas.winfo_width()),
                max(box[3],self.session_canvas.winfo_height())))

    def _reset_session_scroll(self):
        self._update_session_scroll()
        self.session_canvas.yview_moveto(0)

    def _scroll_session(self,event):
        direction=-1 if getattr(event,"num",None)==4 or getattr(event,"delta",0)>0 else 1
        self.session_canvas.yview_scroll(direction*3,"units")
        return "break"

    def _bind_session_scroll(self,widget):
        # Text and its scrollbar scroll the message rather than the form;
        # use the outer scrollbar or wheel elsewhere to scroll the form.
        if not isinstance(widget,(tk.Text,ttk.Scrollbar)):
            widget.bind("<MouseWheel>",self._scroll_session,add="+")
            if self.root.tk.call("tk","windowingsystem")=="x11":
                widget.bind("<Button-4>",self._scroll_session,add="+")
                widget.bind("<Button-5>",self._scroll_session,add="+")
        if isinstance(widget,(tk.Text,ttk.Entry,ttk.Combobox,ttk.Button,ttk.Radiobutton,ttk.Checkbutton)):
            widget.bind("<FocusIn>",lambda e:self.root.after_idle(lambda w=e.widget:self._ensure_session_visible(w)),add="+")
        for child in widget.winfo_children():
            self._bind_session_scroll(child)

    def _ensure_session_visible(self,widget):
        if not widget.winfo_exists() or not widget.winfo_ismapped():
            return
        c=self.session_canvas
        current=c.canvasy(0)
        top=widget.winfo_rooty()-c.winfo_rooty()+current
        bottom=top+widget.winfo_height()
        view=c.winfo_height()
        extent=max(self.session_content.winfo_height(),view)
        if top<current:
            c.yview_moveto(max(0,(top-3)/extent))
        elif bottom>current+view:
            desired=top if bottom-top>view else bottom-view+3
            c.yview_moveto(max(0,desired/extent))

    def edit_message(self):
        """Open an independent, roomy editor; applying only changes the draft."""
        if self.busy or self.mode.get()!="Producer":
            return
        dialog=tk.Toplevel(self.root)
        dialog.title("Edit message value")
        dialog.transient(self.root)
        dialog.geometry(f"{min(660,max(320,self.root.winfo_screenwidth()-80))}x{min(450,max(260,self.root.winfo_screenheight()-100))}")
        dialog.minsize(300,220)
        dialog.columnconfigure(0,weight=1);dialog.rowconfigure(0,weight=1)
        panel=ttk.Frame(dialog,style="Surface.TFrame",padding=14)
        panel.grid(row=0,column=0,sticky="nsew");panel.columnconfigure(0,weight=1);panel.rowconfigure(1,weight=1)
        ttk.Label(panel,text="Message value",style="Heading.TLabel").grid(row=0,column=0,sticky="w",pady=(0,8))
        code=tk.Text(panel,wrap="word",font=("TkFixedFont",11),bg="#f9fcfa",fg=INK,
                     insertbackground=INK,relief="solid",borderwidth=1,padx=10,pady=8,undo=True)
        code.grid(row=1,column=0,sticky="nsew")
        scroll=ttk.Scrollbar(panel,orient="vertical",command=code.yview)
        scroll.grid(row=1,column=1,sticky="ns");code.configure(yscrollcommand=scroll.set)
        code.insert("1.0",self.payload.get("1.0","end-1c"))
        validate=tk.BooleanVar(dialog,value=self.json_mode.get())
        ttk.Checkbutton(panel,text="Validate JSON (uncheck for plain text)",variable=validate).grid(row=2,column=0,columnspan=2,sticky="w",pady=(10,5))
        actions=ttk.Frame(panel,style="Surface.TFrame")
        actions.grid(row=3,column=0,columnspan=2,sticky="ew")
        def apply():
            self.payload.delete("1.0","end")
            self.payload.insert("1.0",code.get("1.0","end-1c"))
            self.json_mode.set(validate.get())
            dialog.destroy()
            self.status.set("Message draft updated · click Send message to publish.")
        ttk.Button(actions,text="Use message",style="Accent.TButton",command=apply).pack(side="right")
        ttk.Button(actions,text="Cancel",command=dialog.destroy).pack(side="right",padx=(0,8))
        dialog.bind("<Escape>",lambda event:dialog.destroy())
        dialog.protocol("WM_DELETE_WINDOW",dialog.destroy)
        dialog.wait_visibility()
        dialog.grab_set()
        code.focus_set()

    def connection(self):
        c=Connection(validate_bootstrap(self.bootstrap.get()),f"kafka-workbench-{self.instance}",self.security)
        c.config()  # early validation before background work
        return c

    def invalidate_metadata(self):
        if self._building:return
        self.metadata={}
        self.topic_box.configure(values=())
        self.metadata_label.set("Connection changed · load topics or enter the topic manually")
        self.refresh_partition_choices()

    def refresh_partition_choices(self):
        if self._building:return
        sentinel=AUTO_PARTITION if self.mode.get()=="Producer" else ALL_PARTITIONS
        values=[sentinel,*[str(x) for x in self.metadata.get(self.topic.get().strip(),[])]]
        self.partition_box.configure(values=values)
        current=self.partition.get()
        if current in (AUTO_PARTITION,ALL_PARTITIONS) and current!=sentinel:
            self.partition.set(sentinel)
        self.update_consumer_controls()

    def mode_changed(self):
        if self._building:return
        mode=self.mode.get()
        if mode=="Producer":
            self.consumer_panel.grid_remove();self.producer_panel.grid()
            self.consumer_actions.grid_remove();self.producer_actions.grid()
        else:
            self.producer_panel.grid_remove();self.consumer_panel.grid()
            self.producer_actions.grid_remove();self.consumer_actions.grid()
        self.refresh_partition_choices()
        self.root.after_idle(self._reset_session_scroll)

    def update_consumer_controls(self):
        if self._building:return
        producing=self.mode.get()=="Producer"
        direct=self.partition.get() not in {AUTO_PARTITION,ALL_PARTITIONS}
        if producing:
            self.partition_hint.configure(text="Automatic routes by key/default partitioner. A number overrides routing.")
            return
        if direct:
            self.partition_hint.configure(text="Direct assignment: read exactly this partition; no group commits.")
            self.offset_hint.configure(text="Start at earliest retained, end of log, or an exact offset.")
            self.commit.set(False)
        else:
            self.partition_hint.configure(text="All partitions: join a group; Kafka assigns work between its members.")
            self.offset_hint.configure(text="Used if the group has no valid committed offsets. Existing commits take precedence.")
            if self.offset.get()==OFFSET_SPECIFIC:self.offset.set(OFFSET_EARLIEST)
        self.offset_box.configure(values=(OFFSET_EARLIEST,OFFSET_LATEST,OFFSET_SPECIFIC) if direct else (OFFSET_EARLIEST,OFFSET_LATEST))
        if self.busy:
            return
        self.group_entry.configure(state="disabled" if direct else "normal")
        self.commit_box.configure(state="disabled" if direct else "normal")
        self.offset_number.configure(state="normal" if direct and self.offset.get()==OFFSET_SPECIFIC else "disabled")
        self.offset_box.configure(state="readonly")

    def sample(self):
        stamp=dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        sample={"event_id":"lab-"+uuid.uuid4().hex[:8],"service":self.key.get() or "api","status":"UP","timestamp":stamp,"latency_ms":42}
        self.payload.delete("1.0","end"); self.payload.insert("1.0",json.dumps(sample,indent=2))

    def set_busy(self, name):
        self.busy=name
        for w in self.lockable:
            state="disabled" if name else ("readonly" if w is self.offset_box else "normal")
            w.configure(state=state)
        self.stop_btn.configure(state="normal" if name=="consume" else "disabled")
        if not name:self.update_consumer_controls()

    def post(self, kind, value=None, cancel: threading.Event | None=None):
        while not self.shutdown.is_set():
            if cancel is not None and cancel.is_set():return False
            try:
                self.events.put((kind,value),timeout=.15);return True
            except queue.Full:continue
        return False

    def start_worker(self, name: str, action: Callable[[],None], security: Security):
        if self.busy or self.closing:return
        self.set_busy(name)
        def run():
            try:
                action()
            except Exception as exc:
                # Never print client configuration or secrets; redaction also covers error messages.
                self.post("error",security.redact(exc))
            finally:
                self.post("done",name)
        self.worker=threading.Thread(target=run,name=f"kafka-{name}-{self.instance}",daemon=True)
        self.worker.start()

    def show_validation(self, exc):
        messagebox.showerror(APP_NAME,str(exc),parent=self.root)

    def load_topics(self):
        try:c=self.connection()
        except Exception as exc:self.show_validation(exc);return
        self.status.set("Connecting to bootstrap server · requesting topic metadata…")
        self.start_worker("metadata",lambda:self.post("metadata",fetch_metadata(c)),c.security)

    def send(self):
        if self.busy or self.mode.get()!="Producer":return
        try:
            c=self.connection();topic=validate_topic(self.topic.get());p=parse_partition(self.partition.get());key,value=encode_message(self.key.get(),self.payload.get("1.0","end-1c"),self.json_mode.get())
        except Exception as exc:self.show_validation(exc);return
        if c.security.protocol=="PLAINTEXT" and not all(s.startswith(("localhost:","127.0.0.1:","[::1]:")) for s in c.bootstrap.split(",")):
            if not messagebox.askyesno("Unencrypted Kafka connection","This is a non-loopback PLAINTEXT connection. Records are not encrypted. Proceed only on an approved isolated lab network. Send this message?",parent=self.root):return
        self.status.set(f"Sending message to {topic} · waiting for broker acknowledgment…")
        def action():
            result=self.producer.send(c,topic,p,key,value)
            self.post("record",result);self.post("status",f"Acknowledged by broker · {result.topic} · P{result.partition} · offset {result.offset}")
        self.start_worker("send",action,c.security)

    def start_consumer(self):
        if self.busy or self.mode.get()!="Consumer":return
        try:
            c=self.connection();p=parse_partition(self.partition.get());start=self.offset.get();specific=None
            if start==OFFSET_SPECIFIC:
                if not self.specific.get().strip().isdigit():raise ValidationError("Enter a non-negative starting offset.")
                specific=int(self.specific.get().strip())
            opt=ConsumerOptions(validate_topic(self.topic.get()),p,self.group.get().strip(),start,specific,self.commit.get() if p is None else False);opt.validate()
        except Exception as exc:self.show_validation(exc);return
        if opt.commit and not messagebox.askyesno("Commit offsets",f"This will advance offsets for group '{opt.group}' on topic '{opt.topic}'. Only continue if this is your own lab group.",parent=self.root):return
        if c.security.protocol=="PLAINTEXT" and not all(s.startswith(("localhost:","127.0.0.1:","[::1]:")) for s in c.bootstrap.split(",")):
            if not messagebox.askyesno("Unencrypted Kafka connection","This is a non-loopback PLAINTEXT connection. Proceed only on an approved isolated lab network. Start consumer?",parent=self.root):return
        self.stop_event=threading.Event();event=self.stop_event
        self.assignment.set("Connecting…")
        self.status.set(f"Starting reader for {opt.topic}…")
        def action():
            self.consumer.run(c,opt,event,
                lambda rec:self.post("record",rec,cancel=event),
                lambda msg:self.post("consumer_status",msg,cancel=event))
            self.post("status","Consumer stopped · ready to start again")
        self.start_worker("consume",action,c.security)

    def stop_consumer(self):
        if self.busy=="consume" and self.stop_event:
            self.stop_event.set();self.status.set("Stopping consumer safely…");self.stop_btn.configure(state="disabled")

    def drain(self):
        if self.shutdown.is_set():return
        for _ in range(125):
            try:kind,value=self.events.get_nowait()
            except queue.Empty:break
            if kind=="record":self.add_record(value)
            elif kind=="metadata":
                self.metadata=value;self.topic_box.configure(values=tuple(value))
                self.refresh_partition_choices()
                self.metadata_label.set(f"Connected · {len(value)} visible topic(s) · select or type a topic")
                self.status.set("Topic metadata retrieved. No topics were created or changed.")
            elif kind=="status":self.status.set(value)
            elif kind=="consumer_status":
                self.status.set(value)
                if value.startswith(("Assigned","Rebalance","Joining","Direct")):self.assignment.set(value)
            elif kind=="error":
                self.status.set("Error · "+short(value,180))
                if not self.closing:messagebox.showerror("Kafka operation failed",value,parent=self.root)
            elif kind=="done":
                if value=="consume":self.assignment.set("Not reading");self.stop_event=None
                self.set_busy("")
                if self.closing:
                    self.shutdown.set();self.root.destroy();return
        self.root.after(70,self.drain)

    def add_record(self,record:Record):
        self.record_seq+=1;rid=str(self.record_seq)
        self.records[rid]=record
        self.tree.insert("","end",iid=rid,values=(record.time,record.direction,record.topic,record.partition,record.offset,short(record.key,70),short(record.value,140),record.status),tags=("sent" if record.direction=="Sent" else "received",))
        if record.direction=="Sent":self.sent+=1
        else:self.received+=1
        self.count_label.set(f"{self.sent:,} sent   ·   {self.received:,} received")
        while len(self.records)>DISPLAY_LIMIT:
            oldest=next(iter(self.records));self.records.pop(oldest);self.tree.delete(oldest)
            if self.selected==oldest:self.selected=None;self.render_inspector()
        if not self.selected:
            self.tree.selection_set(rid);self.tree.focus(rid);self.selected=rid;self.render_inspector()
        self.tree.see(rid)

    def clear_records(self):
        for iid in self.tree.get_children():self.tree.delete(iid)
        self.records.clear();self.selected=None;self.sent=self.received=0;self.count_label.set("0 sent   ·   0 received");self.render_inspector()

    def inspect_selected(self,event=None):
        selection=self.tree.selection();self.selected=selection[0] if selection else None;self.render_inspector()

    def render_inspector(self):
        rec=self.records.get(self.selected);self.inspector.configure(state="normal");self.inspector.delete("1.0","end")
        if rec:
            self.detail_title.set(f"{rec.direction} · {rec.topic} · partition {rec.partition} · offset {rec.offset} · {rec.status}")
            value=rec.value
            if self.pretty.get():
                try:value=json.dumps(json.loads(value),indent=2,ensure_ascii=False)
                except (ValueError,TypeError):pass
            self.inspector.insert("1.0",f"Key: {rec.key}\n\nValue:\n{value}")
        else:self.detail_title.set("Select a message to inspect its key and payload")
        self.inspector.configure(state="disabled")

    def copy_payload(self):
        rec=self.records.get(self.selected)
        if not rec:self.status.set("Select a message first.");return
        self.root.clipboard_clear();self.root.clipboard_append(rec.value);self.status.set("Message payload copied (preview if truncated).")

    def new_instance(self):
        try:
            command, cwd, environment = instance_command()
            subprocess.Popen(command, cwd=cwd, env=environment)
            self.status.set("Started a new independent workbench instance. Connection secrets are not copied.")
        except OSError as exc:messagebox.showerror("New instance",str(exc),parent=self.root)

    def close(self):
        if self.closing:return
        if self.busy=="send":
            if not messagebox.askyesno("Message delivery in progress","Closing now may leave the delivery status unknown. Close anyway?",parent=self.root):return
            self.shutdown.set();self.root.destroy();return
        if self.busy=="consume":
            self.closing=True;self.stop_consumer();self.status.set("Closing · waiting for the consumer to leave cleanly…")
            self.root.after(15_000,self.force_close)
            return
        self.shutdown.set();self.root.destroy()

    def force_close(self):
        if self.closing and not self.shutdown.is_set():self.shutdown.set();self.root.destroy()


def smoke_test(gui=False):
    """Check bundled native Kafka and Tcl/Tk dependencies without network I/O."""
    root=None
    try:
        import confluent_kafka
        assert confluent_kafka.libversion()[0]
        if gui:
            root=tk.Tk()
            app=Workbench(root)
            root.geometry("900x520")
            root.update()
            assert app.payload.winfo_height() >= app.payload.winfo_reqheight()
            assert app.send_btn.winfo_ismapped()
        else:
            interpreter=tk.Tcl()
            assert interpreter.eval("info patchlevel")
        return 0
    except Exception:
        import traceback
        if sys.stderr is not None:
            traceback.print_exc()
        return 1
    finally:
        if root is not None:
            root.destroy()


def main():
    if "--smoke-test-gui" in sys.argv:
        return smoke_test(gui=True)
    if "--smoke-test" in sys.argv:
        return smoke_test()
    root=tk.Tk()
    Workbench(root)
    root.mainloop()
    return 0


if __name__=="__main__":
    sys.exit(main())
