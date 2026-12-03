#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
سيرفر إشارات «لقاء» — نسخة v3 (للنشر العام عبر الشبكات والبلدان)
====================================================================
سيرفر WebSocket بمكتبة Python القياسية فقط (لا يحتاج pip ولا أي مكتبة
خارجية)، يعمل على Python 3.8+.

v3: يقبل الاتصالات من أي شبكة، ويقرأ المنفذ من متغير البيئة PORT إن وُجد
(كما تفعل Render و Fly.io وغيرها من الاستضافات)، وإلا يستخدم 8765.
بهذا يعمل «لقاء» بين هاتفين في بلدين مختلفين، وليس نفس الواي فاي فقط —
بشرط نشر هذا السيرفر على استضافة عامة لها اسم نطاق أو عنوان عام.

ماذا يفعل السيرفر؟
- إنشاء غرفة برمز من 6 أرقام، والانضمام إليها والمغادرة.
- قائمة الحاضرين في كل غرفة.
- تبادل رسائل الإشارة WebRTC بين الأجهزة: offer / answer / ICE candidates.
- محادثة نصية داخل الغرفة.

ما الذي لا يفعله؟
- هذا سيرفر إشارات فقط: يمرّر رسائل الإشارة والمحادثة، ولا ينقل الصوت نفسه.
  الصوت ينتقل مباشرة بين الهاتفين (peer-to-peer) عبر WebRTC بعد تبادل الإشارة.
- ليس سيرفراً عاماً جاهزاً ولا سيرفر Meta: لم يُنشر أي سيرفر عام من هنا.
  الخطوة الأخيرة هي نشر هذا الملف على استضافة عامة (انظر README.md).

التشغيل محلياً:
    python3 server.py
    # أو بمنفذ آخر:  python3 server.py --port 9000
    # أو بمتغير بيئة: PORT=9000 python3 server.py

التشغيل على استضافة عامة: انظر README.md (Render / Fly.io / أي خادم).

ثم في تطبيق «لقاء» على كل هاتف: أدخل عنوان السيرفر العام، مثل
wss://liqa-xxxx.onrender.com أو liqa.example.com:8765، واضغط
«اتصال بالسيرفر العام»، ثم أنشئ اجتماعاً أو انضم برمز الغرفة نفسه.

البروتوكول (رسائل JSON نصية عبر WebSocket):
  العميل -> السيرفر:
    {"type": "join", "room": "123456", "name": "أحمد", "mode": "group",
     "password_hash": "ab12...", "waiting": false}
      mode: "group" جماعية أو "individual" فردية (شخصان فقط).
      password_hash: تجزئة PBKDF2 لكلمة المرور (من التطبيق) — السيرفر
        يقارن التجزئة فقط ولا يرى كلمة المرور الأصلية أبداً.
      waiting: true لتفعيل غرفة الانتظار (المضيف يقبل المنضمين).
    {"type": "hello", "liqa_id": "12345678", "name": "أحمد"}
      تسجيل معرّف لقاء الدائم للاتصال المباشر بالمعرّف.
    {"type": "leave"}
    {"type": "signal", "to": "<id>", "payload": {"kind": "offer", "sdp": "..."}}
    {"type": "signal", "to": "<id>", "payload": {"kind": "ice", "candidate": "..."}}
    {"type": "chat", "text": "مرحباً"}
    {"type": "directory"}   — قائمة كل المتصلين بالسيرفر (للدعوة لمكالمة)
    {"type": "call", "to_liqa": "12345678", "room": "123456"} — دعوة لمكالمة واردة بالمعرّف الدائم
    {"type": "mute", "to": "<id>"} — اطلب من مشارك كتم ميكروفونه
    {"type": "direct_chat", "to_liqa": "12345678", "text": "مرحباً"} — رسالة نصية مباشرة 1:1 خارج الاجتماع
    {"type": "admit", "id": "<id>"} — المضيف يقبل منتظراً من غرفة الانتظار
    {"type": "ping"}
  السيرفر -> العميل:
    {"type": "joined", "room": "123456", "id": "<id>", "peers": [{"id":..,"name":..}]}
    {"type": "peer_joined", "id": "<id>", "name": "أحمد"}
    {"type": "peer_left", "id": "<id>", "name": "أحمد"}
    {"type": "attendees", "peers": [{"id":..,"name":..}]} — قائمة الأسماء الحاضرين
    {"type": "waiting", "room": "123456"} — أنت في غرفة الانتظار بانتظار قبول المضيف
    {"type": "waiting_peer", "id": "<id>", "name": "أحمد"} — منتظر جديد للمضيف
    {"type": "directory", "peers": [{"id":..,"name":..,"room":..,"liqa_id":..}]}
    {"type": "incoming_call", "from": "<id>", "name": "أحمد", "room": "123456"}
    {"type": "mute", "from": "<id>"}
    {"type": "direct_chat", "from": "<id>", "name": "أحمد", "from_liqa": "12345678", "text": "مرحباً", "ts": 1234567890}
    {"type": "direct_chat_sent", "to_liqa": "12345678"}
    {"type": "signal", "from": "<id>", "payload": {...}}
    {"type": "chat", "from": "<id>", "name": "أحمد", "text": "مرحباً"}
    {"type": "error", "message": "...", "code": "wrong_password|room_full|..."}
    {"type": "pong"}
"""

import argparse
import base64
import hashlib
import secrets
import json
import os
import socket
import struct
import threading
import time
import urllib.error
import urllib.request
import uuid

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


# ---------------------------------------------------------------------------
# Appwrite Push — v3.4: إشعارات المكالمات الواردة والرسائل المباشرة فقط
# (رسائل Appwrite المجانية محدودة بـ 1,000 رسالة/شهر — وليس لكل حدث).
# يُرسل السيرفر نفسه Push لمستخدم غير متصل حالياً عبر Appwrite Messaging
# API إلى مستخدمه (users:[appwrite_id])، فيصله الإشعار حتى والتطبيق
# مقفول تماماً. معرّف Appwrite المجهول لكل جهاز يصل في hello ويُحفظ في
# الدليل (liqa_id -> appwrite_id) فيبقى معروفاً حتى بعد انقطاع المستخدم.
# في APK أبداً. بلا بيانات (متغيرات بيئة فارغة) لا يُرسل شيء ولا يتعطل
# السيرفر. مكتبة قياسية فقط (urllib).
# ---------------------------------------------------------------------------

def _appwrite_configured():
    return bool(
        os.environ.get("APPWRITE_ENDPOINT", "").strip()
        and os.environ.get("APPWRITE_PROJECT_ID", "").strip()
        and os.environ.get("APPWRITE_API_KEY", "").strip()
    )


def send_appwrite_push(user_id, title, body, data):
    """إرسال Push واحد لمستخدم Appwrite (users:[userId]).
    title/body في المستوى الأعلى كما يتوقع createPush، وdata للحقول
    المخصصة (type / from_name / room / text ...) التي يستقبلها التطبيق
    داخل data المتداخلة. يعيد True إن قُبل الطلب."""
    endpoint = os.environ.get("APPWRITE_ENDPOINT", "").strip().rstrip("/")
    project = os.environ.get("APPWRITE_PROJECT_ID", "").strip()
    api_key = os.environ.get("APPWRITE_API_KEY", "").strip()
    if not endpoint or not project or not api_key or not user_id:
        return False
    try:
        req = urllib.request.Request(
            endpoint + "/messaging/messages/push",
            data=json.dumps(
                {
                    "messageId": "unique()",
                    "title": title,
                    "body": body,
                    "users": [user_id],
                    "data": data,
                },
                ensure_ascii=False,
            ).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "X-Appwrite-Project": project,
                "X-Appwrite-Key": api_key,
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return 200 <= resp.status < 300
    except (urllib.error.URLError, OSError, ValueError):
        return False


def _push_display(text, name):
    """v3.5.2: نص الإشعار الودود لرسالة مباشرة — أزل بادئة MID
    (معرّف الرسالة) وحوّل علامات التحكم لنص مقروء في درج الإشعارات.
    يعيد (title, body). حمولة data تحتفظ بالنص الخام ليتعامل معه
    التطبيق عند فتح الإشعار."""
    t = text or ""
    if t.startswith("MID|"):
        parts = t.split("|", 2)
        if len(parts) == 3:
            t = parts[2]
    if t.startswith("FRIEND_REQ|"):
        return ("طلب صداقة جديد", f"{name} يريد إضافتك كصديق")
    if t.startswith("FRIEND_ACC|"):
        return ("قبول طلب صداقة", f"{name} قبل طلب صداقتك")
    if t.startswith("FRIEND_DEC|"):
        return ("طلب صداقة", f"{name} رفض طلب صداقتك")
    if t.startswith("MEDIA|"):
        kind = t.split("|")[1] if "|" in t else ""
        return (f"رسالة جديدة من {name}", "🎤 رسالة صوتية" if kind == "voice" else "🖼 صورة")
    if t.startswith("VM|"):
        return (f"رسالة جديدة من {name}", "🎤 رسالة صوتية")
    if t.startswith("IMG|"):
        return (f"رسالة جديدة من {name}", "🖼 صورة")
    if t.startswith("REPLY|"):
        parts = t.split("|", 3)
        return (f"رسالة جديدة من {name}", parts[3] if len(parts) == 4 else t)
    if t.startswith(("REACT|", "EDIT|", "DEL|", "RCPT|", "TYPING|", "STATUS|", "STATUS_MSG|", "KICK|", "GROUPINFO|")):
        return (f"رسالة جديدة من {name}", "رسالة جديدة")
    return (f"رسالة جديدة من {name}", t)


def send_appwrite_push_async(user_id, title, body, data):
    """يبدأ إرسال Push في خيط خلفي (بلا حجب خيط العميل).
    يعيد True إن بدأ الإرسال فعلاً (بيانات Appwrite موجودة)."""
    if not _appwrite_configured():
        return False
    threading.Thread(target=send_appwrite_push, args=(user_id, title, body, data), daemon=True).start()
    return True


# ---------------------------------------------------------------------------
# WebSocket framing (RFC 6455) — مكتبة قياسية فقط
# ---------------------------------------------------------------------------

def _recv_exact(conn, n):
    data = b""
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            raise ConnectionError("closed")
        data += chunk
    return data


def ws_send_text(conn, text):
    """إرسال إطار نصي من السيرفر (بدون masking)."""
    payload = text.encode("utf-8")
    header = bytearray([0x81])
    ln = len(payload)
    if ln < 126:
        header.append(ln)
    elif ln < 65536:
        header.append(126)
        header += struct.pack(">H", ln)
    else:
        header.append(127)
        header += struct.pack(">Q", ln)
    conn.sendall(bytes(header) + payload)


def ws_recv_message(conn):
    """قراءة إطار واحد من العميل، وتعيد (opcode, payload_bytes) أو None عند الإغلاق."""
    try:
        head = _recv_exact(conn, 2)
    except (ConnectionError, OSError):
        return None
    fin = head[0] & 0x80
    opcode = head[0] & 0x0F
    masked = head[1] & 0x80
    ln = head[1] & 0x7F
    if ln == 126:
        ln = struct.unpack(">H", _recv_exact(conn, 2))[0]
    elif ln == 127:
        ln = struct.unpack(">Q", _recv_exact(conn, 8))[0]
    mask = _recv_exact(conn, 4) if masked else b""
    payload = _recv_exact(conn, ln) if ln else b""
    if masked:
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    if opcode == 0x9:  # ping -> pong
        conn.sendall(bytes([0x8A, 0x00]))
        return (opcode, payload)
    if opcode == 0x8:  # close
        return None
    if opcode == 0x1 and fin:
        return (opcode, payload)
    # إطارات مجزأة أو ثنائية: نتجاهلها في هذا السيرفر البسيط
    return (opcode, payload)


def _http_response(conn, status, content_type, body_bytes):
    resp = (
        ("HTTP/1.1 %s\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n" % (status, content_type, len(body_bytes))).encode()
        + body_bytes
    )
    conn.sendall(resp)


# ---------------------------------------------------------------------------
# التخزين الدائم — v3.6.1: ملفا crash-reports.jsonl و groups.json على قرص
# Railway مؤقتان ويُمسحان مع كل إعادة نشر (وهذا سبب اختفاء تقارير الأعطال
# الستة القديمة). لذلك تُحفظ نسخة دائمة في Firebase Realtime Database
# (المشروع liqa-signaling، وضع الاختبار حتى 2027-01-02) تحت /liqa/،
# والملف المحلي يبقى احتياطياً إن تعذّر الوصول إلى Firebase. بعد انتهاء
# وضع الاختبار تفشل قراءة/كتابة Firebase بهدوء ويعود كل شيء للملف المحلي.
# مكتبة قياسية فقط (urllib).
# ---------------------------------------------------------------------------
_RTDB_BASE = os.environ.get(
    "FIREBASE_RTDB_URL", "https://liqa-signaling-default-rtdb.firebaseio.com"
).strip().rstrip("/")


def _rtdb_get(path):
    """قراءة قيمة JSON من Firebase RTDB؛ تعيد None عند أي فشل."""
    try:
        with urllib.request.urlopen(_RTDB_BASE + "/liqa/" + path + ".json", timeout=5) as resp:
            if 200 <= resp.status < 300:
                return json.loads(resp.read().decode("utf-8", "replace"))
    except (urllib.error.URLError, OSError, ValueError):
        pass
    return None


def _rtdb_put(path, value):
    """كتابة قيمة JSON إلى Firebase RTDB؛ تعيد True عند النجاح."""
    try:
        req = urllib.request.Request(
            _RTDB_BASE + "/liqa/" + path + ".json",
            data=json.dumps(value, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="PUT",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return 200 <= resp.status < 300
    except (urllib.error.URLError, OSError, ValueError):
        return False


# ---------------------------------------------------------------------------
# تقارير الأعطال — v3.4.5: التطبيق يرسل تقرير التعطل تلقائياً إلى السيرفر
# (POST /crash-report) فيصل الخطأ الدقيق بدون أن يرسله المستخدم بنفسه،
# وأقرأها من (GET /crash-reports). التقرير فيه نص الخطأ وطراز الجهاز فقط،
# بلا أي بيانات شخصية. يُحفظ في ملف crash-reports.jsonl بجانب server.py.
# ---------------------------------------------------------------------------
_CRASH_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "crash-reports.jsonl")
_CRASH_LOCK = threading.Lock()


def _store_crash_report(report):
    """إضافة تقرير لقائمة التقارير (آخر 50 فقط)، في الملف المحلي
    وفي Firebase (دائم). تُدمج القائمتان حتى لا يمحو تقرير بعد إعادة
    تشغيل السيرفر ما سبقه من تقارير."""
    if isinstance(report, dict):
        for key in ("trace", "error", "stack"):
            if isinstance(report.get(key), str) and len(report[key]) > 30000:
                report[key] = report[key][:30000]
    reports = None
    try:
        with _CRASH_LOCK:
            reports = []
            if os.path.exists(_CRASH_FILE):
                with open(_CRASH_FILE, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            try:
                                reports.append(json.loads(line))
                            except ValueError:
                                pass
            remote = _rtdb_get("crash_reports")
            if isinstance(remote, list):
                seen = {json.dumps(r, ensure_ascii=False, sort_keys=True) for r in reports}
                for r in remote:
                    if isinstance(r, dict):
                        key = json.dumps(r, ensure_ascii=False, sort_keys=True)
                        if key not in seen:
                            reports.append(r)
                            seen.add(key)
            reports.append(report)
            reports = reports[-50:]
            with open(_CRASH_FILE, "w", encoding="utf-8") as f:
                for r in reports:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")
    except OSError:
        pass
    if reports is not None:
        _rtdb_put("crash_reports", reports)


def _read_crash_reports():
    data = _rtdb_get("crash_reports")
    if isinstance(data, list):
        reports = [r for r in data if isinstance(r, dict)][-50:]
        try:
            with _CRASH_LOCK:
                with open(_CRASH_FILE, "w", encoding="utf-8") as f:
                    for r in reports:
                        f.write(json.dumps(r, ensure_ascii=False) + "\n")
        except OSError:
            pass
        return reports
    try:
        with _CRASH_LOCK:
            if not os.path.exists(_CRASH_FILE):
                return []
            with open(_CRASH_FILE, "r", encoding="utf-8") as f:
                reports = []
                for line in f:
                    line = line.strip()
                    if line:
                        try:
                            reports.append(json.loads(line))
                        except ValueError:
                            pass
                return reports[-50:]
    except OSError:
        return []


# ---------------------------------------------------------------------------
# دليل المجموعات العامة — v3.6.0: التطبيق يسجّل المجموعة العامة عند إنشائها
# (POST /groups) ويجلب قائمة المجموعات العامة من (GET /groups) لزر
# «استكشاف المجموعات العامة» في تبويب المجموعات. تُحفظ في Firebase
# (دائم، v3.6.1) وفي groups.json بجانب server.py (احتياطي)؛ تُحذف
# المجموعات الأقدم من 7 أيام، وبحد أقصى 100 مجموعة.
# ---------------------------------------------------------------------------
_GROUPS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "groups.json")
_GROUPS_LOCK = threading.Lock()
_GROUPS_TTL = 7 * 24 * 3600


def _save_groups(groups):
    """حفظ القائمة في Firebase (دائم) وفي الملف المحلي (احتياطي).
    يفترض أن القفل _GROUPS_LOCK ممسوك من المتصل."""
    _rtdb_put("public_groups", groups)
    try:
        with open(_GROUPS_FILE, "w", encoding="utf-8") as f:
            json.dump(groups, f, ensure_ascii=False)
    except OSError:
        pass


def _read_groups():
    """قائمة المجموعات العامة بعد حذف المنتهية (أقدم من 7 أيام)."""
    try:
        with _GROUPS_LOCK:
            groups = _rtdb_get("public_groups")
            if not isinstance(groups, list):
                groups = []
                if os.path.exists(_GROUPS_FILE):
                    with open(_GROUPS_FILE, "r", encoding="utf-8") as f:
                        groups = json.load(f)
                if not isinstance(groups, list):
                    return []
            now = time.time()
            fresh = [g for g in groups
                     if isinstance(g, dict) and g.get("code") and g.get("name")
                     and now - float(g.get("ts", 0)) < _GROUPS_TTL]
            fresh = fresh[-100:]
            _save_groups(fresh)
            return fresh
    except (OSError, ValueError, TypeError):
        return []


def _register_group(entry):
    """تسجيل/تحديث مجموعة عامة بالكود (إدخال واحد لكل كود)."""
    try:
        with _GROUPS_LOCK:
            groups = _rtdb_get("public_groups")
            if not isinstance(groups, list):
                groups = []
                if os.path.exists(_GROUPS_FILE):
                    try:
                        with open(_GROUPS_FILE, "r", encoding="utf-8") as f:
                            groups = json.load(f)
                    except ValueError:
                        groups = []
            if not isinstance(groups, list):
                groups = []
            now = time.time()
            groups = [g for g in groups
                      if isinstance(g, dict) and g.get("code") != entry["code"]
                      and now - float(g.get("ts", 0)) < _GROUPS_TTL]
            groups.append(entry)
            groups = groups[-100:]
            _save_groups(groups)
            return True
    except OSError:
        return False


# ---------------------------------------------------------------------------
# إصدار معرّف المستخدم — v3.7.0: عند أول تشغيل يطلب التطبيق من السيرفر
# معرّفاً خاصاً بالمستخدم يتكون من حرفين (كحد أدنى) + 9 أرقام
# (مثال: AB123456789)، ويُحفظ في التطبيق ويُستخدم في طلبات الصداقة
# والمراسلة المباشرة (يكتب الشخص معرّف الآخر ليبعت له). يحل محل نظام
# liqa_id الرقمي القديم (8 أرقام). يُسجَّل كل معرّف صادر في Firebase
# (دائم) وفي registered_ids.json بجانب server.py (احتياطي) لضمان
# عدم التكرار؛ وإن تعذّر الوصول للسيرفر يولّد التطبيق معرّفاً محلياً
# بنفس الصيغة (احتمال التكرار ضئيل: 26^2 × 10^9 تركيبة).
# ---------------------------------------------------------------------------
_IDS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "registered_ids.json")
_IDS_LOCK = threading.Lock()
_ID_LETTERS = "ABCDEFGHJKLMNPQRSTUVWXYZ"  # بلا I و O لتفادي الالتباس


def _generate_user_id():
    """معرّف جديد: حرفان + 9 أرقام، مثال AB123456789."""
    letters = "".join(secrets.choice(_ID_LETTERS) for _ in range(2))
    digits = "".join(secrets.choice("0123456789") for _ in range(9))
    return letters + digits


def _register_user_id():
    """يصدر معرّفاً فريداً ويسجّله (Firebase أولاً، ثم الملف المحلي)."""
    try:
        with _IDS_LOCK:
            ids = _rtdb_get("registered_ids")
            if not isinstance(ids, dict):
                ids = {}
                if os.path.exists(_IDS_FILE):
                    try:
                        with open(_IDS_FILE, "r", encoding="utf-8") as f:
                            ids = json.load(f)
                    except ValueError:
                        ids = {}
            if not isinstance(ids, dict):
                ids = {}
            for _ in range(50):
                new_id = _generate_user_id()
                if new_id not in ids:
                    ids[new_id] = time.time()
                    _rtdb_put("registered_ids", ids)
                    try:
                        with open(_IDS_FILE, "w", encoding="utf-8") as f:
                            json.dump(ids, f, ensure_ascii=False)
                    except OSError:
                        pass
                    return new_id
            return _generate_user_id()
    except OSError:
        return _generate_user_id()


def ws_handshake(conn):
    """قراءة طلب HTTP وإتمام مصافحة WebSocket. تعيد True عند النجاح."""
    request = b""
    while b"\r\n\r\n" not in request:
        chunk = conn.recv(4096)
        if not chunk:
            return False
        request += chunk
        if len(request) > 65536:
            return False
    text = request.decode("utf-8", "replace")
    lines = text.split("\r\n")
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    # فحص صحي عادي عبر HTTP (GET / بدون Upgrade) + نقاط تقارير الأعطال
    if "upgrade" not in headers.get("connection", "").lower():
        method = ""
        path = "/"
        if lines and lines[0]:
            parts = lines[0].split(" ")
            if len(parts) >= 2:
                method = parts[0].upper()
                path = parts[1].split("?")[0]
        if method == "POST" and path == "/crash-report":
            try:
                total = int(headers.get("content-length", "0") or 0)
            except ValueError:
                total = 0
            total = max(0, min(total, 200000))
            _, _, rest = request.partition(b"\r\n\r\n")
            body = rest
            while len(body) < total:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                body += chunk
            try:
                report = json.loads(body[:total].decode("utf-8", "replace"))
                if not isinstance(report, dict):
                    report = {"raw": str(report)[:20000]}
            except ValueError:
                report = {"raw": body[:total].decode("utf-8", "replace")[:20000]}
            report["received_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            _store_crash_report(report)
            _http_response(conn, "200 OK", "application/json; charset=utf-8", b'{"status":"ok"}')
            return False
        if method == "GET" and path == "/crash-reports":
            data = json.dumps(_read_crash_reports(), ensure_ascii=False).encode("utf-8")
            _http_response(conn, "200 OK", "application/json; charset=utf-8", data)
            return False
        if method == "GET" and path == "/groups":
            data = json.dumps(_read_groups(), ensure_ascii=False).encode("utf-8")
            _http_response(conn, "200 OK", "application/json; charset=utf-8", data)
            return False
        if method == "POST" and path == "/groups":
            try:
                total = int(headers.get("content-length", "0") or 0)
            except ValueError:
                total = 0
            total = max(0, min(total, 10000))
            _, _, rest = request.partition(b"\r\n\r\n")
            body = rest
            while len(body) < total:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                body += chunk
            try:
                entry = json.loads(body[:total].decode("utf-8", "replace"))
            except ValueError:
                entry = None
            ok = False
            if isinstance(entry, dict):
                code = str(entry.get("code", "")).strip()
                name = str(entry.get("name", "")).strip()
                if 4 <= len(code) <= 8 and code.isdigit() and name:
                    ok = _register_group({
                        "code": code,
                        "name": name[:80],
                        "desc": str(entry.get("desc", ""))[:200],
                        "host": str(entry.get("host", ""))[:40],
                        "ts": time.time(),
                    })
            _http_response(conn, "200 OK" if ok else "400 Bad Request",
                           "application/json; charset=utf-8",
                           b'{"status":"ok"}' if ok else b'{"status":"bad_request"}')
            return False
        if method in ("GET", "POST") and path == "/register":
            # v3.7.0: إصدار معرّف مستخدم جديد (حرفان + 9 أرقام).
            new_id = _register_user_id()
            data = json.dumps({"status": "ok", "id": new_id}, ensure_ascii=False).encode("utf-8")
            _http_response(conn, "200 OK", "application/json; charset=utf-8", data)
            return False
        body = b"Liqa signaling server running. Connect with a WebSocket client on /ws\n"
        resp = (
            b"HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\n"
            b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body
        )
        conn.sendall(resp)
        return False
    key = headers.get("sec-websocket-key", "")
    if not key:
        return False
    accept = base64.b64encode(
        hashlib.sha1((key + WS_GUID).encode()).digest()
    ).decode()
    resp = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        "Sec-WebSocket-Accept: " + accept + "\r\n\r\n"
    )
    conn.sendall(resp.encode())
    return True


# ---------------------------------------------------------------------------
# الغرف والحاضرون
# ---------------------------------------------------------------------------

class Room:
    def __init__(self, code):
        self.code = code
        self.members = {}  # client_id -> {"name": str, "conn": socket, "send_lock": Lock}
        self.waiting = {}  # client_id -> {"name": str, "conn": socket, "send_lock": Lock}
        self.mode = "group"       # "group" جماعية أو "individual" فردية (شخصان فقط)
        self.password = ""        # تجزئة كلمة مرور الاجتماع (فارغة = بلا قفل) — لا يُحفظ النص الأصلي
        self.waiting_enabled = False  # غرفة انتظار: المضيف يقبل المنضمين
        self.host_id = None       # أول منضم = المضيف

    def broadcast(self, msg, exclude_id=None):
        data = json.dumps(msg, ensure_ascii=False)
        for cid, m in list(self.members.items()):
            if cid == exclude_id:
                continue
            try:
                with m["send_lock"]:
                    ws_send_text(m["conn"], data)
            except (OSError, ConnectionError):
                pass

    def peer_list(self):
        return [{"id": cid, "name": m["name"]} for cid, m in self.members.items()]

    def broadcast_attendees(self):
        """قائمة الأسماء الحاضرين لكل المتصلين في الغرفة."""
        self.broadcast({"type": "attendees", "peers": self.peer_list()})


class SignalingServer:
    def __init__(self, host="0.0.0.0", port=8765):
        self.host = host
        self.port = port
        self.rooms = {}  # code -> Room
        self.clients = {}  # client_id -> {"name": str, "room": str, "conn": socket, "send_lock": Lock, "liqa_id": str}
        # v3.4: دليل Push الدائم — liqa_id -> {"appwrite_id": str, "name": str}؛
        # يُحدَّث في كل hello فيبقى معروفاً حتى بعد انقطاع المستخدم.
        self.directory = {}
        self.lock = threading.Lock()

    def send(self, conn, lock, msg):
        with lock:
            ws_send_text(conn, json.dumps(msg, ensure_ascii=False))

    def send_to(self, client_id, msg):
        """إرسال رسالة لمتصل محدد عبر السجل العام (لدعوات المكالمات والكتم)."""
        with self.lock:
            target = self.clients.get(client_id)
        if target is None:
            return False
        try:
            with target["send_lock"]:
                ws_send_text(target["conn"], json.dumps(msg, ensure_ascii=False))
            return True
        except (OSError, ConnectionError):
            return False

    def push_for_liqa(self, target_liqa, title, body, data):
        """Push لمستخدم غير متصل عبر معرّف لقاء — يبحث في الدليل عن معرّف
        Appwrite المجهول لذلك المستخدم. يعيد True إن بدأ الإرسال."""
        with self.lock:
            entry = self.directory.get(target_liqa, {})
        appwrite_id = entry.get("appwrite_id", "")
        if not appwrite_id:
            return False
        return send_appwrite_push_async(appwrite_id, title, body, data)

    def handle_client(self, conn, addr):
        client_id = uuid.uuid4().hex[:8]
        send_lock = threading.Lock()
        room = None
        name = "ضيف"
        print(f"[+] اتصال جديد {addr} id={client_id}", flush=True)
        try:
            if not ws_handshake(conn):
                return
            with self.lock:
                self.clients[client_id] = {"name": name, "room": "", "conn": conn, "send_lock": send_lock, "liqa_id": ""}
            while True:
                frame = ws_recv_message(conn)
                if frame is None:
                    break
                opcode, payload = frame
                if opcode != 0x1:
                    continue
                try:
                    msg = json.loads(payload.decode("utf-8"))
                except (ValueError, UnicodeDecodeError):
                    self.send(conn, send_lock, {"type": "error", "message": "رسالة ليست JSON"})
                    continue
                mtype = msg.get("type")
                if mtype == "ping":
                    self.send(conn, send_lock, {"type": "pong"})
                elif mtype == "hello":
                    # تسجيل معرّف لقاء الدائم للاتصال المباشر بالمعرّف.
                    liqa_id = str(msg.get("liqa_id", "")).strip()[:8]
                    if liqa_id:
                        name = str(msg.get("name", "ضيف"))[:40] or "ضيف"
                        appwrite_id = str(msg.get("appwrite_id", "")).strip()[:64]
                        with self.lock:
                            self.clients[client_id]["liqa_id"] = liqa_id
                            self.clients[client_id]["name"] = name
                            self.clients[client_id]["appwrite_id"] = appwrite_id
                            # v3.4: الدليل الدائم لـ Push (يبقى بعد الانقطاع).
                            if appwrite_id:
                                self.directory[liqa_id] = {"appwrite_id": appwrite_id, "name": name}
                        self.send(conn, send_lock, {"type": "hello_ok", "liqa_id": liqa_id})
                        print(f"[hello] {name} سجّل معرّف لقاء {liqa_id}", flush=True)
                    else:
                        self.send(conn, send_lock, {"type": "error", "message": "معرّف لقاء مفقود", "code": "bad_liqa_id"})
                elif mtype == "join":
                    code = str(msg.get("room", "")).strip()
                    if len(code) < 4:
                        self.send(conn, send_lock, {"type": "error", "message": "رمز غرفة غير صالح", "code": "bad_code"})
                        continue
                    name = str(msg.get("name", "ضيف"))[:40] or "ضيف"
                    mode = str(msg.get("mode", "group")).strip() or "group"
                    if mode not in ("group", "individual"):
                        mode = "group"
                    # كلمة المرور تصل مجزّأة (PBKDF2 من التطبيق)؛ والسيرفر يقارن التجزئة
                    # فقط ولا يحفظ كلمة المرور الأصلية أبداً. للتوافق: إن وصلت كلمة
                    # مرور نصية من عميل قديم، تُجزأ هنا بـ SHA-256 قبل المقارنة.
                    password_hash = str(msg.get("password_hash", "")).strip()[:128]
                    if not password_hash and msg.get("password"):
                        password_hash = hashlib.sha256(
                            str(msg.get("password", "")).encode("utf-8")).hexdigest()
                    waiting_wanted = bool(msg.get("waiting", False))
                    with self.lock:
                        room = self.rooms.get(code)
                        is_new = room is None
                        if is_new:
                            room = Room(code)
                            room.mode = mode
                            room.password = password_hash
                            room.waiting_enabled = waiting_wanted
                            room.host_id = client_id
                            self.rooms[code] = room
                        # قفل بكلمة مرور: يحددها منشئ الغرفة (مقارنة تجزئة بتجزئة).
                        if room.password and password_hash != room.password:
                            self.send(conn, send_lock, {
                                "type": "error", "message": "كلمة مرور الاجتماع غير صحيحة",
                                "code": "wrong_password",
                            })
                            room = None
                            continue
                        # غرفة فردية: شخصان فقط.
                        if room.mode == "individual" and len(room.members) >= 2:
                            self.send(conn, send_lock, {
                                "type": "error", "message": "هذه الغرفة فردية ومكتملة — شخصان فقط",
                                "code": "room_full",
                            })
                            room = None
                            continue
                        # غرفة انتظار: المنضم الجديد ينتظر قبول المضيف.
                        if room.waiting_enabled and room.members and client_id != room.host_id:
                            room.waiting[client_id] = {
                                "name": name, "conn": conn, "send_lock": send_lock,
                            }
                            self.clients[client_id]["name"] = name
                            self.clients[client_id]["room"] = code
                            self.send(conn, send_lock, {"type": "waiting", "room": code})
                            room.broadcast(
                                {"type": "waiting_peer", "id": client_id, "name": name},
                            )
                            print(f"[{code}] {name} ({client_id}) في غرفة الانتظار", flush=True)
                            continue
                        room.members[client_id] = {
                            "name": name, "conn": conn, "send_lock": send_lock,
                        }
                        self.clients[client_id]["name"] = name
                        self.clients[client_id]["room"] = code
                        peers = [p for p in room.peer_list() if p["id"] != client_id]
                    self.send(conn, send_lock, {
                        "type": "joined", "room": code, "id": client_id, "peers": peers,
                        "mode": room.mode, "host": room.host_id == client_id,
                        "locked": bool(room.password),
                    })
                    room.broadcast(
                        {"type": "peer_joined", "id": client_id, "name": name},
                        exclude_id=client_id,
                    )
                    room.broadcast_attendees()
                    print(f"[{code}] انضم {name} ({client_id}) — الحاضرون: {len(room.members)}", flush=True)
                elif mtype == "admit":
                    # المضيف يقبل منتظراً من غرفة الانتظار.
                    if room is None or room.host_id != client_id:
                        self.send(conn, send_lock, {"type": "error", "message": "القبول للمضيف فقط", "code": "not_host"})
                        continue
                    wid = str(msg.get("id", ""))
                    with self.lock:
                        w = room.waiting.pop(wid, None)
                        if w is None:
                            continue
                        room.members[wid] = w
                        self.clients[wid]["room"] = room.code
                        peers = [p for p in room.peer_list() if p["id"] != wid]
                    self.send(w["conn"], w["send_lock"], {
                        "type": "joined", "room": room.code, "id": wid, "peers": peers,
                        "mode": room.mode, "host": False, "locked": bool(room.password),
                    })
                    room.broadcast(
                        {"type": "peer_joined", "id": wid, "name": w["name"]},
                        exclude_id=wid,
                    )
                    room.broadcast_attendees()
                    print(f"[{room.code}] قبل المضيف {w['name']} ({wid}) من غرفة الانتظار", flush=True)
                elif mtype == "directory":
                    with self.lock:
                        peers = [
                            {"id": cid, "name": c["name"], "room": c["room"],
                             "liqa_id": c.get("liqa_id", "")}
                            for cid, c in self.clients.items() if cid != client_id
                        ]
                    self.send(conn, send_lock, {"type": "directory", "peers": peers})
                elif mtype == "call":
                    # دعوة مكالمة: بالمعرّف الدائم أولاً، أو بمعرّف الاتصال.
                    target_liqa = str(msg.get("to_liqa", "")).strip()
                    target = str(msg.get("to", ""))
                    code = str(msg.get("room", "")).strip()
                    if len(code) < 4:
                        self.send(conn, send_lock, {"type": "error", "message": "دعوة بلا غرفة", "code": "bad_call"})
                        continue
                    target_id = None
                    if target_liqa:
                        with self.lock:
                            for cid, c in self.clients.items():
                                if c.get("liqa_id") == target_liqa:
                                    target_id = cid
                                    break
                    elif target:
                        target_id = target
                    if target_id is None:
                        # v3.4: غير متصل عبر المقبس — أرسل له Push (إن وُجد معرّف لقاء
                        # وبيانات Appwrite) فيصله الإشعار حتى والتطبيق مقفول.
                        pushed = False
                        if target_liqa:
                            pushed = self.push_for_liqa(target_liqa, f"مكالمة واردة من {name}",
                                "اضغط للرد على المكالمة", {
                                "type": "incoming_call",
                                "from_name": name, "from_id": client_id, "room": code,
                            })
                        if pushed:
                            self.send(conn, send_lock, {"type": "error", "message": "الشخص غير متصل الآن — أُرسل له إشعار بالمكالمة.", "code": "peer_offline_push"})
                        else:
                            self.send(conn, send_lock, {"type": "error", "message": "الشخص غير متصل الآن أو معرّفه غير صحيح", "code": "peer_offline"})
                        continue
                    ok = self.send_to(target_id, {
                        "type": "incoming_call", "from": client_id, "name": name, "room": code,
                        "from_liqa": self.clients.get(client_id, {}).get("liqa_id", ""),
                    })
                    if not ok:
                        pushed = False
                        if target_liqa:
                            pushed = self.push_for_liqa(target_liqa, f"مكالمة واردة من {name}",
                                "اضغط للرد على المكالمة", {
                                "type": "incoming_call",
                                "from_name": name, "from_id": client_id, "room": code,
                            })
                        if pushed:
                            self.send(conn, send_lock, {"type": "error", "message": "الشخص غير متصل الآن — أُرسل له إشعار بالمكالمة.", "code": "peer_offline_push"})
                        else:
                            self.send(conn, send_lock, {"type": "error", "message": "الشخص غير متصل الآن", "code": "peer_offline"})
                elif mtype == "mute":
                    target = str(msg.get("to", ""))
                    if not target:
                        continue
                    self.send_to(target, {"type": "mute", "from": client_id})
                elif mtype == "direct_chat":
                    # رسالة نصية مباشرة 1:1 بمعرّف لقاء — تصل للطرف الآخر فقط.
                    target_liqa = str(msg.get("to_liqa", "")).strip()
                    target = str(msg.get("to", ""))
                    text = str(msg.get("text", ""))[:2000]
                    if not text:
                        continue
                    target_id = None
                    if target_liqa:
                        with self.lock:
                            for cid, c in self.clients.items():
                                if c.get("liqa_id") == target_liqa:
                                    target_id = cid
                                    break
                    elif target:
                        target_id = target
                    if target_id is None:
                        # v3.4: غير متصل عبر المقبس — أرسل له Push برسالة (إن وُجد
                        # معرّف لقاء وبيانات Appwrite) فيصله الإشعار حتى والتطبيق مقفول.
                        pushed = False
                        if target_liqa:
                            _pt, _pb = _push_display(text, name)
                            pushed = self.push_for_liqa(target_liqa, _pt,
                                _pb, {
                                "type": "direct_chat",
                                "from_name": name, "from_id": client_id,
                                "from_liqa": self.clients.get(client_id, {}).get("liqa_id", ""),
                                "text": text, "ts": int(time.time()),
                            })
                        if pushed:
                            self.send(conn, send_lock, {"type": "error", "message": "الشخص غير متصل الآن — أُرسل له إشعار بالرسالة.", "code": "peer_offline_push"})
                        else:
                            self.send(conn, send_lock, {"type": "error", "message": "الشخص غير متصل الآن أو معرّفه غير صحيح", "code": "peer_offline"})
                        continue
                    ok = self.send_to(target_id, {
                        "type": "direct_chat", "from": client_id, "name": name,
                        "from_liqa": self.clients.get(client_id, {}).get("liqa_id", ""),
                        "text": text, "ts": int(time.time()),
                    })
                    if ok:
                        self.send(conn, send_lock, {"type": "direct_chat_sent", "to_liqa": target_liqa})
                    else:
                        pushed = False
                        if target_liqa:
                            _pt, _pb = _push_display(text, name)
                            pushed = self.push_for_liqa(target_liqa, _pt,
                                _pb, {
                                "type": "direct_chat",
                                "from_name": name, "from_id": client_id,
                                "from_liqa": self.clients.get(client_id, {}).get("liqa_id", ""),
                                "text": text, "ts": int(time.time()),
                            })
                        if pushed:
                            self.send(conn, send_lock, {"type": "error", "message": "الشخص غير متصل الآن — أُرسل له إشعار بالرسالة.", "code": "peer_offline_push"})
                        else:
                            self.send(conn, send_lock, {"type": "error", "message": "الشخص غير متصل الآن", "code": "peer_offline"})
                elif mtype == "leave":
                    self._leave_room(room, client_id, name)
                    room = None
                elif mtype == "signal":
                    target = str(msg.get("to", ""))
                    payload = msg.get("payload")
                    if room is None or not target or payload is None:
                        self.send(conn, send_lock, {"type": "error", "message": "إشارة بلا غرفة أو بلا مستقبل"})
                        continue
                    target_member = room.members.get(target)
                    if target_member is None:
                        self.send(conn, send_lock, {"type": "error", "message": "المستقبل غير موجود في الغرفة"})
                        continue
                    try:
                        with target_member["send_lock"]:
                            ws_send_text(target_member["conn"], json.dumps(
                                {"type": "signal", "from": client_id, "payload": payload},
                                ensure_ascii=False,
                            ))
                    except (OSError, ConnectionError):
                        pass
                elif mtype == "chat":
                    text = str(msg.get("text", ""))[:2000]
                    if room is None or not text:
                        continue
                    room.broadcast(
                        {"type": "chat", "from": client_id, "name": name, "text": text},
                        exclude_id=None,
                    )
                else:
                    self.send(conn, send_lock, {"type": "error", "message": f"نوع رسالة غير معروف: {mtype}"})
        except (OSError, ConnectionError):
            pass
        finally:
            self._leave_room(room, client_id, name)
            with self.lock:
                self.clients.pop(client_id, None)
            try:
                conn.close()
            except OSError:
                pass
            print(f"[-] انقطع {addr} id={client_id}", flush=True)

    def _leave_room(self, room, client_id, name):
        if room is None:
            return
        with self.lock:
            was_member = client_id in room.members
            room.members.pop(client_id, None)
            room.waiting.pop(client_id, None)
            empty = not room.members and not room.waiting
            if empty:
                self.rooms.pop(room.code, None)
            elif was_member and room.host_id == client_id and room.members:
                # انتقلت المضيف إلى أول باقٍ في الغرفة.
                room.host_id = next(iter(room.members))
        if not empty and was_member:
            room.broadcast({"type": "peer_left", "id": client_id, "name": name})
            room.broadcast_attendees()
            print(f"[{room.code}] غادر {name} ({client_id})", flush=True)
        elif empty:
            print(f"[{room.code}] أُغلقت الغرفة (فارغة)", flush=True)

    def serve(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(50)
        print(f"سيرفر إشارات «لقاء» يعمل على {self.host}:{self.port}", flush=True)
        print("أدخل هذا العنوان في التطبيق على كل هاتف، ثم أنشئ اجتماعاً أو انضم بالرمز.", flush=True)
        try:
            while True:
                conn, addr = srv.accept()
                t = threading.Thread(target=self.handle_client, args=(conn, addr), daemon=True)
                t.start()
        except KeyboardInterrupt:
            print("\nإيقاف السيرفر.", flush=True)
        finally:
            srv.close()


def main():
    # v3: المنفذ من متغير البيئة PORT أولاً (Render / Fly.io / أي استضافة)،
    # ثم من --port، ثم الافتراضي 8765.
    env_port = None
    try:
        env_port = int(os.environ.get("PORT", "")) or None
    except (TypeError, ValueError):
        env_port = None
    parser = argparse.ArgumentParser(description="Liqa signaling server (stdlib only)")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=env_port or 8765)
    args = parser.parse_args()
    print(f"سيرفر إشارات «لقاء» v3 — يقبل اتصالات من أي شبكة على {args.host}:{args.port}", flush=True)
    SignalingServer(args.host, args.port).serve()


if __name__ == "__main__":
    main()
