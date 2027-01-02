"""Store-local close policy for customer requests filed through Eve."""
from contextlib import closing
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from zoneinfo import ZoneInfo


_BOUNDARY = ("close", "closed", "reopen", "reopened")
_LEFT_OUT = re.compile(r"([A-Za-z][A-Za-z ]{0,40}?) was left out", re.I)
# WhatsApp ids are one long token; iMessage ids are hyphenated UUIDs.
_PROVIDER = re.compile(r"\b(?:[0-9A-Fa-f]{8}(?:-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}|[A-Z0-9]{16,})\b")
_QTAG = re.compile(r"\[Q\d+:[a-z0-9-]+\]", re.I)
_QUOTED = re.compile(r'["“]([^"“”]{30,})["”]')
# A straight-quoted result may itself contain curly quotes, e.g. a button name.
_STRAIGHT_QUOTED = re.compile(r'"([^"]{30,})"')


def _rows(path):
    with path.open(encoding="utf8") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def _ms(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000


def _timestamp_ms(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value.strip():
        return _ms(value)
    return None


def _kind(event):
    by = event.get("by")
    if isinstance(by, dict):
        return str(by.get("kind") or "")
    return ""


def check_close(store, before, after):
    """Run at the SQLite write boundary, including accept, force and bulk closes."""
    tenant = before.get("client_id")
    if not tenant or before.get("status") == "closed" or after.get("status") != "closed":
        return
    policy = store.with_suffix(".eve-delivery.json")
    ref = before["ref"]
    history = after.get("history") or []
    fresh = history[len(before.get("history") or []):]
    reviewing = bool(fresh and fresh[0].get("event") == "private_review")
    if not policy.exists() and not reviewing:
        return
    try:
        # A worker review is valid only in the very write that closes it.
        # Recompute against the persisted ticket and current intake, never
        # credit a review copied from an earlier attempt or another ticket.
        if reviewing:
            review = fresh[0]
            if (len(fresh) == 2 and fresh[1].get("event") == "close"
                    and internal_scope(before) == internal_scope(after)
                    and _kind(review) == "worker" and review.get("by", {}).get("worker") == after.get("closed_by")
                    and review.get("proof") == worker_review(policy, before, after.get("resolution"),
                                                            review.get("key"), after.get("closed_by"))):
                return
            raise ValueError("Private review changed before close.")
        if not _eve_managed(policy, tenant) or _basis(policy, before):
            return
        internal = internal_candidate(policy, before)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error) as exc:
        raise ValueError(f"{ref}: cannot verify Eve delivery. Reconcile privately before closing.") from exc
    if internal:
        raise ValueError(f"{ref}: missing confirmed private authorization. Do not send. "
                         f"Review with wt authorize-private {ref} --check. "
                         "For completed private checks use wt close --private-review with verified evidence.")
    raise ValueError(f"{ref}: missing confirmed final customer delivery. Check the original chat and "
                     "receipt before any send. Use --final only for an authorized, verified result. "
                     "If a sent message already gave that result, record it: "
                     f"wt answer {ref} 'Message <provider id> covers this ticket.' "
                     "If that chat post is tagged for other tickets, name each tag and "
                     "quote the result from the post in double quotes. "
                     "The same line credits a reply a team member typed in this ticket's own chat: "
                     "give that message's id and quote it in double quotes.")


def _eve_managed(policy, tenant):
    """Internal producers also use client_id, so it alone does not mean Eve.

    A tenant Eve holds data for stays gated even when the allowlist missed it.
    """
    config = json.loads(policy.read_text())
    if tenant in config["clients"]:
        return True
    data = Path(config["data"])
    if (data / "intake-seeds" / (tenant + ".json")).exists():
        return True
    for channel in ("imessage", "whatsapp", "telegram"):
        links = data / (channel + "-links.json")
        if links.exists() and tenant in json.loads(links.read_text()).values():
            return True
    return any(r.get("tenantId") == tenant for r in _rows(data / "requests.jsonl"))


def close_basis(store, ticket):
    """Read-only close reason including internal-private, or empty when unproven."""
    policy = store.with_suffix(".eve-delivery.json")
    if not policy.exists() or not ticket.get("client_id"):
        return ""
    return _basis(policy, ticket)


def _basis(policy, ticket):
    config = json.loads(policy.read_text())
    if ticket.get("client_id") not in config["clients"]:
        return ""
    data = Path(config["data"])
    ref = ticket["ref"]
    tenant = ticket["client_id"]
    requests = [r for r in _rows(data / "requests.jsonl")
                if r.get("tenantId") == tenant and (r.get("ticketRef") or "").split(":")[0] == ref]
    seed = data / "intake-seeds" / (tenant + ".json")
    if not requests and seed.exists():
        requests = [r for r in json.loads(seed.read_text())["requests"]
                    if r.get("tenantId") == tenant and (r.get("ticketRef") or "").split(":")[0] == ref]
    if _internal_authorized(ticket, policy):
        return "internal-private"
    if not requests and _scheduled_receipt(data, ticket):
        return "receipt"
    if not requests and _worker_filed_receipt(data, ticket):
        return "receipt"
    if requests and all(r.get("fromTeam") is True for r in requests):
        return "staff"
    if len(requests) != 1:
        return ""
    return _request_basis(data, ticket, requests[0])


def _local_filing(ticket):
    """Require original local filing provenance and exclude scheduled outreach."""
    history = ticket.get("history") or []
    filed = history[0] if history else {}
    submitter = ticket.get("submitter") or ""
    text = ticket.get("text") or ""
    return bool(
        ticket.get("source") == "wt" and not ticket.get("submitter_explicit")
        and re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", submitter)
        and filed.get("event") == "filed" and _kind(filed) == "system"
        and filed.get("source") == "wt" and filed.get("submitter") == submitter
        and filed.get("project") == ticket.get("project")
        and filed.get("at") == ticket.get("created_at")
        and not _owner_claim(ticket, ticket)
        and not re.search(r"send one follow-up|origin:|REQ-|WT_TICKET_REF|PILOT_DELIVERY", text, re.I)
    )


def _internal_tracking(ticket):
    text = ticket.get("text") or ""
    return bool(
        _local_filing(ticket) and not ticket.get("dedupe_key")
        and "Coordinator session owns this; no worker needed." in text
    )


def _build_link(ticket):
    """The original ref must agree in the filing key and explicit no-send brief."""
    key = ticket.get("dedupe_key") or ""
    project = ticket.get("project") or ""
    match = re.fullmatch(re.escape(project.lower()) + r"([1-9]\d*)-[a-z0-9-]+", key)
    if not match or not _local_filing(ticket):
        return None
    ref = project + "-" + match[1]
    text = ticket["text"]
    if ref == ticket["ref"]:
        return None
    if f"Internal build for {ref}. Already answered. No customer outreach." in text.splitlines():
        return ref
    # Legacy clinic briefs predate the explicit declaration.
    if (not re.search(r"\bbuild\b", text, re.I)
            or not re.search(r"(?<![\w-])" + re.escape(ref)
                             + r", already answered; the clinic needs no further message\b", text)
            or not re.search(r"(?im)^- No [^.\n]*\bclinic message\.", text)):
        return None
    return ref


def _build_evidence(data, ticket, ref, requests):
    """Prove an earlier result for review only. Never credit it as this build's delivery."""
    if len(requests) != 1:
        return None
    request = requests[0]
    tenant = ticket["client_id"]
    chat = request.get("chatId")
    if (not chat or request.get("tenantId") != tenant or request.get("fromTeam")
            or request.get("transport") != "whatsapp" or not request.get("id")
            or _route(data, ticket, request) != ("whatsapp", chat)):
        return None
    answer = next((h for h in reversed(ticket["history"]) if h.get("event") == "answer"), {})
    text = answer.get("text") or ""
    ids = set(_PROVIDER.findall(text))
    if (_kind(answer) not in ("worker", "human") or len(ids) != 1
            or not text.startswith(f"Message {min(ids)} covers this ticket.")):
        return None
    mid = min(ids)
    outbox = data / "whatsapp-outbox.jsonl"
    if not outbox.exists():
        return None
    posts = [r for r in _rows(outbox) if any(mid in (r.get(k) or []) for k in ("messageIds", "sentIds"))]
    if len(posts) != 1:
        return None
    row = posts[0]
    if (row.get("tenantId") != tenant or row.get("chatId") != chat or _tags(row) != {ref}
            or row.get("messageIds") != [mid] or not row.get("receiptId")
            or any(row.get(k) is not True for k in ("live", "delivery", "finalReply"))
            or any(row.get(k) for k in ("handoff", "expectsAnswer", "delayNotice", "held"))
            or not _names_and_quotes({ref}, row.get("publicText") or "", text)):
        return None
    at = _ms(row["at"])
    if not _ms(request["createdAt"]) < at < _ms(ticket["created_at"]) <= _ms(answer["at"]):
        return None
    result = _final_receipt(data, row, "whatsapp", ref)
    if result is None:
        return None
    digest = hashlib.sha256(json.dumps([request, row, result, answer, ticket["dedupe_key"]],
                                       sort_keys=True).encode()).hexdigest()
    return dict(original=ref, request=request["id"], message=mid, digest=digest)


def _final_receipt(data, row, transport, ref):
    """The gateway's only record of this one-message post, confirmed as ref's final delivery."""
    path = data / "worker-updates.sqlite"
    if not path.exists():
        return None
    mid, = row["messageIds"]
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
        results = [json.loads(raw) for raw, in db.execute(
            "SELECT result FROM worker_updates WHERE result LIKE ?", ("%" + mid + "%",))]
    if len(results) != 1:
        return None
    result = results[0]
    if (result.get("ok") is not True or result.get("live") is not True
            or result.get("chatId") != row["chatId"] or result.get("messageIds") != [mid]
            or result.get("confirmedAt") != round(_ms(row["at"]))
            or result.get("finalDelivery") != dict(tenantId=row["tenantId"], transport=transport, ref=ref)):
        return None
    return result


_LOOKUP = ("Check current records and report evidence privately. "
           "No changes or outreach authorized. Client question follows.\n")


def _pilot_filing(ticket):
    filed = (ticket.get("history") or [{}])[0]
    return (ticket.get("source") == filed.get("source") == "wt"
            and ticket.get("submitter_explicit") is True
            and ticket.get("submitter") == filed.get("submitter") == "site-agent-pilot"
            and filed.get("event") == "filed" and _kind(filed) == "system"
            and filed.get("project") == ticket.get("project")
            and filed.get("at") == ticket.get("created_at"))


def _lookup_review(data, ticket, key):
    """Match gateway/live-question.mjs against native Eve data, never prose alone."""
    if not _pilot_filing(ticket):
        return None

    def matches(row):
        return ((row.get("ticketRef") or "").split(":")[0] == ticket["ref"]
                or row.get("idempotencyKey") == key)

    rows = [r for r in _rows(data / "requests.jsonl") if matches(r)]
    if len(rows) != 1 or any(matches(r) for path in (data / "intake-seeds").glob("*.json")
                             for r in json.loads(path.read_text())["requests"]):
        return None
    row = rows[0]
    # Fail closed on a new producer schema (e.g. an explicit delivery promise).
    if set(row) != {"id", "tenantId", "transport", "chatId", "title", "details", "kind",
                    "idempotencyKey", "ticketRef", "status", "createdAt"}:
        return None
    rid = row.get("id") or ""
    title = "Verify current operation for " + rid
    details = row.get("details") or ""
    if not (row.get("tenantId") == ticket["client_id"] and row.get("ticketRef") == ticket["ref"]
            and row.get("idempotencyKey") == key and re.fullmatch(r"REQ-[0-9a-f]{6}", rid)
            and row["kind"] == "other" and row["createdAt"] and row["status"] == "open"
            and row.get("title") == ticket.get("title") == ticket.get("note") == title
            and row.get("transport") and row.get("chatId") and _route(data, ticket, row)
            and details.startswith(_LOOKUP) and details[len(_LOOKUP):].strip()
            and not _owner_claim(ticket, row)):
        return None
    header, _, body = (ticket.get("text") or "").partition("\n\nRequest\n")
    if not (re.fullmatch(r"Request from .+ at .+ \(kind: other\), filed by their assistant\.", header)
            and body.startswith(details + "\n\n")
            and body[len(details):].startswith(("\n\nWorker instructions\n",
                                               "\n\nWhat the client has already been told in this chat\n"))
            and body.endswith("\n\nRequest: " + rid)):
        return None
    digest = hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest()
    return {"lookup": rid, "digest": digest}


def internal_review(policy, ticket):
    """Return the linked evidence, {} for coordinator tracking, or None if ineligible."""
    ref = _build_link(ticket)
    key = ticket.get("dedupe_key") or ""
    lookup = re.fullmatch(r"live-check:[0-9a-f]{64}", key)
    if not lookup and not ref and not _internal_tracking(ticket):
        return None
    config = json.loads(policy.read_text())
    if ticket.get("client_id") not in config["clients"]:
        return None
    data = Path(config["data"])

    if lookup:
        return _lookup_review(data, ticket, key)

    def records():
        yield from _rows(data / "requests.jsonl")
        for path in (data / "intake-seeds").glob("*.json"):
            yield from json.loads(path.read_text())["requests"]

    originals = []
    for row in records():
        key = (row.get("ticketRef") or "").split(":")[0]
        if key == ticket["ref"]:
            return None
        if key == ref:
            originals.append(row)
    return _build_evidence(data, ticket, ref, originals) if ref else {}


def completed_lookup(summary):
    """Worker attestation, not a keyword match against the customer's words."""
    match = re.fullmatch(r"Private check complete (REQ-[0-9a-f]{6})[.] No reply owed[.] (\S.*)",
                         summary or "", re.DOTALL)
    return match[1] if match else ""


def worker_review(policy, ticket, resolution, key, worker):
    """An evidence-backed internal task, never a customer delivery receipt."""
    from . import queue
    if not policy.exists():
        raise ValueError("Private review policy unavailable.")
    link = internal_review(policy, ticket)
    if link is None or "original" in link or not worker or not key:
        raise ValueError("Not a private lookup or internal cancellation.")
    res = resolution if isinstance(resolution, dict) else {}
    if (not res.get("no_code") or not (res.get("summary") or "").strip()
            or any(res.get(k) for k in ("commit", "unresolved", "watches", "follow_ups", "superseded_by"))
            or ticket.get("duplicate_of") or queue.effective_gates(ticket)
            or queue.group_role(ticket) or queue.supervision_owns(ticket)
            or ticket.get("pipeline_foreign") or ticket.get("pending_answer")
            or (ticket.get("answer_dispatch") or {}).get("state") in ("pending", "dispatching")):
        raise ValueError("Private review requires completed, ungated, no-code work.")
    lookup = link.get("lookup")
    parked = queue.private_wait_ready(ticket, link)
    if parked:
        if key != ticket["wait"]["revision"]:
            raise ValueError("Stale private review revision.")
    elif (not lookup or key != lookup or ticket.get("status") != "in_progress"
          or ticket.get("claimed_by") != worker or ticket.get("needs_input")
          or ticket.get("parked") or queue.current_wait(ticket)):
        raise ValueError("Not a private completion wait or the assigned lookup worker.")

    if not parked:
        if (completed_lookup(res["summary"]) != lookup
                or any(h.get("event") in (*_BOUNDARY, "answer", "edit", "reject", "block")
                       or (h.get("event") == "comment" and not h.get("recheck")
                           and not str(h.get("text", "")).startswith("RELATED_LINK "))
                       for h in ticket.get("history") or [])):
            raise ValueError("A fresh lookup and a completed private check are required.")
        return dict(scope=internal_scope(ticket), link=link, evidence="worker-summary")

    # Require the worker report from immediately before this private block.
    found_block = False
    for event in reversed(ticket.get("history") or []):
        kind = event.get("event")
        if kind == "block" and not found_block:
            found_block = True
            continue
        if kind == "comment" and event.get("recheck") and _kind(event) == "system":
            continue
        if kind in (*_BOUNDARY, "answer", "edit", "reject", "block", "comment"):
            break
        if not found_block or kind != "progress" or _kind(event) != "worker":
            continue
        evidence = event.get("text") or ""
        if not evidence.strip():
            break
        if lookup:
            if lookup not in evidence or lookup not in res["summary"]:
                break
        elif not (re.search(r"\bcancell?(?:ed|ation)\b", evidence, re.I)
                  and "cancelled visit" in ticket.get("block_question", "").splitlines()[0]
                  and "cancel" in res["summary"].lower()):
            break
        return dict(scope=internal_scope(ticket), link=link, evidence_at=event["at"],
                    evidence_sha256=hashlib.sha256(evidence.encode()).hexdigest())
    raise ValueError("Missing current worker progress evidence for private completion.")


def internal_candidate(policy, ticket):
    return internal_review(policy, ticket) is not None


def internal_scope(ticket):
    keys = ("ref", "client_id", "created_at", "submitter", "title", "note", "text")
    payload = json.dumps([ticket.get(k) for k in keys], ensure_ascii=True)
    return hashlib.sha256(payload.encode()).hexdigest()


def _internal_authorized(ticket, policy):
    # A comment or answer can carry a caller-selected attribution. Only the
    # dedicated interactive action writes this event. Later directions win.
    for event in reversed(ticket.get("history") or []):
        kind = event.get("event")
        if kind == "authorize_private":
            return (event.get("by") == {"kind": "human"} and bool(event.get("at"))
                    and event.get("scope") == internal_scope(ticket)
                    and isinstance(event.get("link", {}), dict)
                    and event.get("link", {}) == internal_review(policy, ticket)
                    and isinstance(event.get("text"), str) and bool(event["text"].strip()))
        if kind in (*_BOUNDARY, "answer", "comment", "block", "edit", "reject"):
            return False
    return False


def _scheduled_receipt(data, ticket):
    """One same-day WhatsApp follow-up, explicitly routed through its origin.

    The scheduled job has no intake of its own. Never inherit the original's
    close basis. Require a unique approved delivery and a single audited answer.
    """
    text = ticket.get("text") or ""
    if not text.startswith("Send ONE follow-up ") or not ticket.get("dedupe_key"):
        return False
    eastern = ZoneInfo("America/New_York")
    created = datetime.fromisoformat(ticket["created_at"].replace("Z", "+00:00"))
    if created.tzinfo is None:
        return False
    day = created.astimezone(eastern)
    window = f"WhatsApp group, today ({day:%A, %b} {day.day}, {day.year}, ET) only."
    if not text.splitlines()[0].endswith(window) or text.count("Origin:") != 1:
        return False
    origin = re.search(r"^Origin: ([A-Z0-9-]+-([1-9]\d*)) / (REQ-[a-f0-9]+)\.", text, re.M)
    if not origin or text.count("WT_TICKET_REF=") != 1 or text.count("PILOT_DELIVERY_CHAT=") != 1:
        return False
    ref, number, request_id = origin.groups()
    command = re.search(r"^WT_TICKET_REF=(\S+) .*?PILOT_DELIVERY_CHAT='(\d+@g\.us)' ", text, re.M)
    if (not command or command[1] != ref or ref == ticket["ref"]
            or ref.rsplit("-", 1)[0] != ticket["ref"].rsplit("-", 1)[0]):
        return False
    chat = command[2]
    tenant = ticket["client_id"]
    originals = [r for r in _rows(data / "requests.jsonl")
                 if r.get("tenantId") == tenant and
                 (r.get("id") == request_id or (r.get("ticketRef") or "").split(":")[0] == ref)]
    if len(originals) != 1:
        return False
    request = originals[0]
    if (request.get("id") != request_id or request.get("ticketRef") != ref
            or request.get("fromTeam") or request.get("transport") != "whatsapp"
            or request.get("chatId") != chat or _route(data, ticket, request) != ("whatsapp", chat)
            or not request.get("createdAt") or _ms(request["createdAt"]) > created.timestamp() * 1000):
        return False

    return _approved_followup(data, ticket, ref, number, chat, day)


def _approved_followup(data, ticket, ref, number, chat, day):
    tenant = ticket["client_id"]
    path = data / "whatsapp-outbox.jsonl"
    if not path.exists():
        return False
    deliveries = []
    for row in _rows(path):
        if (row.get("tenantId") != tenant or row.get("chatId") != chat
                or row.get("live") is not True or row.get("delivery") is not True
                or ref not in (row.get("ticketRef"), *(row.get("ticketRefs") or []))):
            continue
        sent = datetime.fromisoformat(row["at"].replace("Z", "+00:00"))
        if sent.tzinfo is None:
            return False
        if sent.astimezone(day.tzinfo).date() == day.date():
            deliveries.append(row)
    if len(deliveries) != 1:
        return False
    row = deliveries[0]
    mids = row.get("messageIds")
    public = row.get("publicText") or ""
    if (row.get("approvedOnCard") is not True or row.get("handoff") or row.get("expectsAnswer")
            or row.get("ticketRef") != ref or row.get("ticketRefs") not in (None, [], [ref])
            or not public.startswith(f"#{number}\n") or not row.get("receiptId")
            or not isinstance(mids, list) or len(mids) != 1
            or not isinstance(mids[0], str) or not _PROVIDER.fullmatch(mids[0])):
        return False
    at = _ms(row["at"])
    if at <= _since(ticket, data, "whatsapp", chat, honor_handoff=False):
        return False
    for event in ticket.get("history") or []:
        answer = event.get("text") or ""
        if (event.get("event") == "answer" and event.get("at") and _ms(event["at"]) >= at
                and answer.startswith(f"Message {mids[0]} covers this ticket.")
                and _credits(dict(row, message=public), ticket["ref"], [answer])):
            return True
    return False


def _without_releases(ticket):
    """History minus a worker giving up its own claim, which rejects no result."""
    kept, claimant = [], None
    for event in ticket.get("history") or []:
        name, worker = event.get("event"), (event.get("by") or {}).get("worker")
        if (name == "reopen" and event.get("reason") == "released" and _kind(event) == "worker"
                and worker and worker == claimant):
            claimant = None
            continue
        if name == "claim":
            claimant = worker
        elif name in (*_BOUNDARY, "accept", "reject"):
            claimant = None
        kept.append(event)
    return kept


def _worker_filed_receipt(data, ticket):
    """A client ticket a worker filed itself, answered by a combined final reply (WT-177).

    It has no intake row to supply a route. The latest answer must cite one final
    reply, name every tag the post carries and quote the result. Each other tag
    must be a genuine request from that chat.

    WhatsApp: the tenant has exactly one linked chat and the post was approved on
    a card. iMessage (WT-220): a tenant has several chats and sends without a card.
    approvedOnCard only marks posts that were held for one, so its absence proves
    nothing. The post must instead carry one other ticket's tag, in the chat that
    ticket was requested in, with the gateway's receipt for its final delivery.
    """
    tenant, ref = ticket["client_id"], ticket["ref"]
    # Eve writes an intake row for everything it files, so a missing one is lost
    # data, not a worker's ticket. Scheduled follow-ups have their own rules.
    if (ticket.get("submitter") in (None, "", "site-agent-pilot")
            or str(ticket.get("dedupe_key") or "").startswith("site-request:")
            or (ticket.get("text") or "").startswith("Send ONE follow-up ")
            or _owner_claim(ticket, ticket)):
        return False
    routes = []
    for channel in ("imessage", "whatsapp", "telegram"):
        links = data / (channel + "-links.json")
        if links.exists():
            routes.extend((channel, chat) for chat, owner in json.loads(links.read_text()).items()
                          if owner == tenant)
    channels = {channel for channel, _ in routes}
    if channels != {"imessage"} and (channels != {"whatsapp"} or len(routes) != 1):
        return False
    transport = routes[0][0]
    imessage = transport == "imessage"
    chats = [chat for _, chat in routes]
    answers = [e for e in ticket.get("history") or [] if e.get("event") == "answer"]
    if not answers or _kind(answers[-1]) not in ("worker", "human"):
        return False
    text = answers[-1].get("text") or ""
    cited = set(_PROVIDER.findall(text))
    if len(cited) != 1 or not text.startswith(f"Message {min(cited)} covers this ticket."):
        return False
    path = data / (transport + "-outbox.jsonl")
    if not path.exists():
        return False
    posts = [row for row in _rows(path)
             if cited & {str(mid) for key in ("messageIds", "sentIds") for mid in row.get(key) or []}]
    if len(posts) != 1:
        return False
    row = posts[0]
    if (row.get("tenantId") != tenant or row.get("chatId") not in chats
            or any(row.get(key) is not True for key in ("live", "delivery", "finalReply"))
            or (not imessage and row.get("approvedOnCard") is not True)
            or any(row.get(key) for key in ("handoff", "expectsAnswer", "delayNotice", "held"))
            or row.get("messageIds") != list(cited) or not row.get("receiptId")):
        return False
    chat, at = row["chatId"], _ms(row["at"])
    filed = dict(ticket, history=_without_releases(ticket)) if imessage else ticket
    # A later handoff in any of the tenant's chats reopens the promise.
    if (at <= max(_since(filed, data, transport, linked, honor_handoff=True) for linked in chats)
            or not answers[-1].get("at") or _ms(answers[-1]["at"]) < at):
        return False
    tags = _tags(row)
    if not tags or not _names_and_quotes(tags, row.get("publicText") or "", text):
        return False
    if imessage and (len(tags) != 1 or ref in tags
                     or _final_receipt(data, row, transport, min(tags)) is None):
        return False
    requests = list(_rows(data / "requests.jsonl"))
    # _basis looked only at this tenant; a row anywhere else is a conflict.
    if any((r.get("ticketRef") or "").split(":")[0] == ref for r in requests):
        return False
    for tag in tags - {ref}:
        found = [r for r in requests if (r.get("ticketRef") or "").split(":")[0] == tag]
        if (len(found) != 1 or found[0].get("tenantId") != tenant
                # The gateway receipt already proves a real reply to a team request.
                or (found[0].get("fromTeam") and not imessage)
                or (found[0].get("transport"), found[0].get("chatId")) != (transport, chat)
                or not found[0].get("createdAt") or _ms(found[0]["createdAt"]) > at):
            return False
    return True


def _hash_json(value):
    raw = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def _withdrawal_comment(ticket):
    """Only a single unqualified follow-up in the original filing cycle."""
    reply = claimant = None
    for event in ticket.get("history", []):
        name = event.get("event")
        if name == "comment" and (event.get("by") or {}).get("worker") == "eve-client-reply":
            if reply or _kind(event) != "human":
                return None
            body = event.get("text", "")
            if not re.fullmatch(r"Client follow-up\n(?i:never mind\. i figured it out\.)", body):
                return None
            reply = event
        elif name == "reopen" and _kind(event) == "system" and event.get("reason") == "waiting on ticket dependencies":
            continue
        elif name == "edit" and set(event.get("fields") or {}) <= {"blocked_by", "blocked_by_until_closed"}:
            continue
        elif name == "claim":
            claimant = (event.get("by") or {}).get("worker")
        elif name in ("filed", "filing_hint"):
            continue
        elif name == "comment":
            # CLI progress comments can be labelled human with the claimant's worker ID.
            worker = (event.get("by") or {}).get("worker", "")
            if _kind(event) == "worker" or (worker and worker == claimant):
                continue
            return None
        else:
            return None
    return reply


def _withdrawn(data, ticket, request, route):
    """Verify a silent WhatsApp handoff followed by the requester's own withdrawal."""
    if route[0] != "whatsapp" or not (reply := _withdrawal_comment(ticket)):
        return False
    ref, tenant, chat = ticket["ref"], ticket["client_id"], route[1]
    rid, key = request.get("id"), request.get("idempotencyKey")
    details = request.get("details")
    text = ticket.get("text") or ""
    if not (request.get("transport") == "whatsapp" and request.get("chatId") == chat
            and request.get("ticketRef") == ref and request.get("status") == "open"
            and not request.get("fromTeam") and details and key and rid
            and request.get("title") == ticket.get("title") == ticket.get("note")
            and ("\n\nRequest\n" + details + "\n\n") in text and text.endswith("\n\nRequest: " + rid)
            and _pilot_filing(ticket)):
        return False

    def matches(row):
        return (row.get("id") == rid or row.get("idempotencyKey") == key
                or (row.get("ticketRef") or "").split(":")[0] == ref)

    if ([r for r in _rows(data / "requests.jsonl") if matches(r)] != [request]
            or any(matches(r) for path in (data / "intake-seeds").glob("*.json")
                   for r in json.loads(path.read_text())["requests"])):
        return False
    if not (data / "whatsapp-outbox.jsonl").is_file():
        return False
    acks = [r for r in _rows(data / "whatsapp-outbox.jsonl")
            if ref == r.get("ticketRef") or ref in (r.get("ticketRefs") or [])
            or ref in (r.get("handoffRefs") or [])]
    if len(acks) != 1:
        return False
    ack = acks[0]
    if not (ack.get("tenantId") == tenant and ack.get("chatId") == chat
            and ack.get("ticketRefs") == ack.get("handoffRefs") == [ref]
            and ack.get("silentAck") is True and ack.get("live") is False
            and ack.get("handoff") == key.split(":")[0] and key.startswith("wrun_")):
        return False

    def read(path, sql, params):
        if not path.is_file():
            return []
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
            return db.execute(sql, params).fetchall()

    filed = _ms(ticket["created_at"])
    events = read(data / "whatsapp-seen.json.sqlite",
                  "SELECT id, batch, received, tenant, phase FROM events WHERE chat=? AND received>=? "
                  "ORDER BY received LIMIT 3", (chat, filed - 60000))
    if len(events) != 2:
        return False
    original, cancel = events
    at = _ms(reply["at"])
    if not (original[2] <= filed <= _ms(request["createdAt"]) <= _ms(ack["at"]) < cancel[2]
            <= at + 999 and at - cancel[2] <= 60000):
        return False
    # Eve durable-inbox single-message bursts and worker-notices routing key.
    for event_id, batch, _, owner, phase in events:
        if owner != tenant or phase != "done" or batch != _hash_json([event_id]):
            return False
    notice = _hash_json([ref, tenant, "whatsapp", chat, "burst:" + cancel[1]])
    if not read(data / "worker-notices.sqlite",
                "SELECT 1 FROM notices WHERE id=? AND ref=? AND state='wt_accepted' AND created BETWEEN ? AND ?",
                (notice, ref, at, at + 60000)):
        return False

    # The seen ledger discards bodies. Independently check the bridge archive,
    # including newer messages that the gateway may not have processed yet.
    messages = read(Path.home() / ".local/share/becky-whatsapp/conversations.sqlite3",
                    "SELECT message_id, ts, sender_id, body, kind, source, from_me FROM messages "
                    "WHERE chat_id=? AND ts>=? AND NOT (kind IS 'reactionMessage' AND body='') "
                    "ORDER BY ts LIMIT 3", (chat, (original[2] - 5000) / 1000))
    if len(messages) != 2:
        return False
    for event, (mid, ts, sender, body, kind, source, mine) in zip(events, messages):
        if not (json.loads(event[0]) == [chat, mid] and abs(ts * 1000 - event[2]) <= 5000
                and sender and sender == messages[0][2] and body and kind == "conversation"
                and source == "gcp-live" and mine == 0):
            return False
    return messages[0][1] < messages[1][1] and reply["text"] == "Client follow-up\n" + messages[1][3]


def _request_basis(data, ticket, request):
    route = _route(data, ticket, request)
    # A subject the coordinator says was left out is never treated as covered
    # by a combined customer delivery, even when that answer also cites one.
    # That claim also blocks a private settlement until the direct answer is seen.
    if route is not None and _owner_claim(ticket, request):
        transport, chat = route
        created = request.get("createdAt") or ticket.get("created_at")
        if (_seen_after(data, transport, chat, _ms(created)) or _owner_replied(data, ticket, request, route)
                or _cited_team_message(data, ticket, route)):
            return "owner-handled"
        return ""
    if route is not None and _owner_replied(data, ticket, request, route):
        return "owner-handled"
    if route is not None and _final_proof(data, ticket, request, route):
        return "final"
    if route is not None and route[0] != "telegram" and _reconciled(data, ticket, request, route):
        return "receipt"
    if route is not None and _cited_team_message(data, ticket, route):
        return "owner-handled"
    if _private_resolution(ticket):
        return "private"
    if route and _withdrawn(data, ticket, request, route):
        return "withdrawn"
    return ""


def _route(data, ticket, request):
    tenant = ticket["client_id"]
    # Telegram is eligible only as an explicit original route. Its short,
    # chat-local IDs must never participate in legacy receipt reconciliation.
    routes = []
    for channel in ("imessage", "whatsapp", "telegram"):
        if channel == "telegram" and not (request.get("transport") == channel and request.get("chatId")):
            continue
        links = data / (channel + "-links.json")
        if links.exists():
            routes.extend((channel, chat) for chat, owner in json.loads(links.read_text()).items()
                          if owner == tenant)
    if request.get("chatId") or request.get("transport"):
        routes = [r for r in routes if r == (request.get("transport"), request.get("chatId"))]
    if len(routes) != 1:
        return None
    return routes[0]


def _since(ticket, data, transport, chat, *, honor_handoff):
    """Anchor for a receipt. System reopens are administrative and do not move it.

    A later handoff still invalidates a plain finalDelivery. An answer that cites
    a provider id keeps the original send time, so that handoff does not erase it.
    """
    since = _ms(ticket["created_at"])
    for event in ticket.get("history") or []:
        if not isinstance(event, dict) or event.get("event") not in _BOUNDARY:
            continue
        if _kind(event) == "system":
            continue
        at = event.get("at")
        if isinstance(at, str) and at:
            since = max(since, _ms(at))
    if honor_handoff:
        path = data / (transport + "-outbox.jsonl")
        ref = ticket["ref"]
        if path.exists():
            for row in _rows(path):
                refs = [row.get("ticketRef"), *(row.get("ticketRefs") or [])]
                if (row.get("tenantId") == ticket["client_id"] and row.get("chatId") == chat
                        and _filing_note(row, ref) and row.get("live") and ref in refs):
                    since = max(since, _ms(row["at"]))
    return since


def _filing_note(row, ref):
    """A handoff post is a filing note only for the tickets it hands off."""
    if not row.get("handoff"):
        return False
    return not row.get("handoffRefs") or ref in row["handoffRefs"]


def _answers(ticket):
    for event in ticket.get("history") or []:
        if isinstance(event, dict) and event.get("event") == "answer":
            text = event.get("text")
            if isinstance(text, str):
                yield text


def _owner_replied(data, ticket, _request, route):
    path = data / "owner-replies.jsonl"
    if not path.exists():
        return False
    transport, chat = route
    tenant = ticket["client_id"]
    ref = ticket["ref"]
    since = _since(ticket, data, transport, chat, honor_handoff=True)
    # Eve's automatic answer asks the holder to verify a possible match.
    # If the holder asks the owner again, the old match cannot settle that
    # new question. Keep this boundary local to the inferred reply ledger:
    # explicit receipts and later direct settlements have their own rules.
    checking_match = False
    for event in ticket.get("history") or []:
        if not isinstance(event, dict):
            continue
        if event.get("event") == "answer":
            by = event.get("by")
            checking_match = isinstance(by, dict) and by.get("worker") == "eve-client-reply"
        elif (checking_match and event.get("event") == "block" and _kind(event) == "worker"
              and event.get("kind") == "input" and event.get("wait_on") == "owner"):
            boundary = _timestamp_ms(event.get("at"))
            if boundary is None:
                return False
            since = max(since, boundary)
            checking_match = False
    for row in _rows(path):
        if (row.get("tenantId") != tenant or row.get("chatId") != chat
                or row.get("transport") != transport):
            continue
        if (row.get("ticketRef") or "").split(":")[0] != ref:
            continue
        # The gateway annotates word overlap for review even when the owner
        # answered a different ticket. Preserve pre-basis ledger entries.
        if "basis" in row and row["basis"] not in ("ref", "question", "quote", "current"):
            continue
        text = row.get("text")
        if not isinstance(text, str) or not text.strip():
            continue
        at = _timestamp_ms(row.get("at"))
        if at is not None and at > since:
            return True
    return False


def _cited_team_message(data, ticket, route):
    """An answer cites a message a team member typed in this ticket's own chat (INTAKE-135).

    Eve links a direct reply to a ticket by shared words and can miss one. Its chat
    ledger still holds the message, with the role taken from the sender when it
    arrived; Eve's own posts are never in it. The ledger does not say which ticket the
    message answers, so the citing answer must quote it. Reactions and messages that
    only ask something are not answers.
    """
    # A quote inside the message may arrive shell-escaped from `wt answer`.
    answers = [(set(_PROVIDER.findall(text)), text.replace('\\"', '"')) for text in _answers(ticket)
               if "covers this ticket" in text.lower()]
    path = data / "worker-notices.sqlite"
    if not any(ids for ids, _text in answers) or not path.exists():
        return False
    transport, chat = route
    since = _since(ticket, data, transport, chat, honor_handoff=True)
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'chat_messages'").fetchone():
            return False
        for ids, text in answers:
            for provider_id in ids:
                # Same key as messageKey() in Eve's gateway/worker-notices.mjs.
                key = hashlib.sha256(json.dumps(["chat-message", transport, provider_id],
                                                separators=(",", ":")).encode()).hexdigest()
                row = db.execute(
                    "SELECT body FROM chat_messages WHERE id = ? AND tenant = ? AND transport = ?"
                    " AND chat = ? AND role = 'team' AND at > ?",
                    (key, ticket["client_id"], transport, chat, since),
                ).fetchone()
                if row and _is_answer(row[0]) and _quotes_message(row[0], text):
                    return True
    return False


def _is_answer(body):
    body = body.strip()
    if not body or body.startswith("[Reaction:"):
        return False
    return not all(part.endswith("?") for part in re.split(r"(?<=[.!?])\s+|\n+", body) if part)


def _quotes_message(body, text):
    """The answer quotes the whole message, or a long enough part of it."""
    whole, text_ = _plain(body), _plain(text)
    return (any(left + whole + right in text_ for left, right in ('""', "\u201c\u201d"))
            or _names_and_quotes(set(), body, text))


def _owner_claim(ticket, request):
    title = str(request.get("title") or "")
    return any(_left_out_matches(text, title) for text in _answers(ticket))


def _private_hold(text):
    """True when this text forbids client outreach and terminally settles/stops the ticket.

    A claim that a customer message covers the ticket stays on the receipt path.
    """
    low = text.lower()
    if "covers this ticket" in low:
        return False
    send_forbidden = any(phrase in low for phrase in (
        "do not send", "don't send", "no client send", "no message sent",
        "no outreach", "stop pursuing",
    ))
    settled = (
        ("privately" in low and ("settle" in low or "private resolution" in low))
        or any(phrase in low for phrase in (
            "settle privately", "private resolution", "leave it unverified",
            "leave unverified", "stand down", "withdraw",
        ))
        or ("stop pursuing" in low and "no outreach" in low)
    )
    return send_forbidden and settled


def _qtags(text):
    return {tag.lower() for tag in _QTAG.findall(text)}


def _is_direct_human_answer(event):
    by = event.get("by") if isinstance(event.get("by"), dict) else {}
    return (event.get("event") == "answer" and _kind(event) == "human"
            and by.get("worker") in (None, "", "ccc"))


def _held_findings_report(text):
    """A named no-message order must be reaffirmed in the final reporting instruction."""
    low = " ".join(text.lower().split())
    if "covers this ticket" in low:
        return False
    order = re.match(r"(?:\[q\d+:[a-z0-9-]+\] )?do not message ([\w'-]+)\. ", low)
    if not order:
        return False
    recipient = re.escape(order.group(1))
    return bool(re.search(
        rf"(?:^|[.,] )keep the outbound hold to {recipient} intact,? and report "
        r"what [\w -]+ (?:was|were) found(?: and matched)?\.?$", low,
    ))


def _owner_takeover(history):
    """Only a direct, unconditional handoff ends outreach without a receipt."""
    for event in reversed(history):
        if not isinstance(event, dict):
            continue
        text = event.get("text")
        if event.get("event") == "comment" and _kind(event) == "human":
            # The owner conversation bridge echoes the answer as a comment.
            # Any other human follow-up may change the instruction.
            if not isinstance(text, str) or not text.startswith("From the owner, in his conversation: "):
                return False
            text = text.removeprefix("From the owner, in his conversation: ")
        elif event.get("event") == "answer":
            if not _is_direct_human_answer(event) or not isinstance(text, str):
                return False
        else:
            continue
        normalized = " ".join(text.lower().replace("’", "'").split())
        if not re.fullmatch(
            r"(?:\[q\d+:[a-z0-9-]+\] )?(?:don't|do not) (?:answer|reply)"
            r"[,.;!]? i(?: will|'ll) handle(?: it| this)?[.!]?", normalized,
        ):
            return False
        if event.get("event") == "answer":
            return True
    return False


def _private_resolution(ticket):
    """Direct human stop/no-outreach answer, or same [Qtag] on a worker-free human comment and routed answer."""
    history = ticket.get("history") or []
    start = 0
    for idx, event in enumerate(history):
        if (isinstance(event, dict) and event.get("event") in ("reopen", "reopened")
                and _kind(event) != "system"):
            start = idx + 1
    human = set()
    answered = set()
    current = history[start:]
    for event in current:
        if not isinstance(event, dict):
            continue
        text = event.get("text")
        if not isinstance(text, str) or not _private_hold(text):
            continue
        if _is_direct_human_answer(event):
            return True
        tags = _qtags(text)
        if not tags:
            continue
        by = event.get("by") if isinstance(event.get("by"), dict) else {}
        if event.get("event") == "comment" and _kind(event) == "human" and not by.get("worker"):
            human.update(tags)
        elif event.get("event") == "answer":
            answered.update(tags)
    if human & answered or _owner_takeover(current):
        return True
    # Only the latest direct answer can authorize a findings report under hold.
    for event in reversed(current):
        if isinstance(event, dict) and _is_direct_human_answer(event):
            text = event.get("text")
            return isinstance(text, str) and _held_findings_report(text)
    return False


def _left_out_matches(text, title):
    match = _LEFT_OUT.search(text)
    if not match:
        return False
    low = text.lower()
    if "answered" not in low or "directly" not in low:
        return False
    words = [word for word in re.findall(r"[A-Za-z]+", match.group(1)) if len(word) > 3]
    if not words:
        return False
    return all(word.lower() in title.lower() for word in words)


def _provider_ids(ticket):
    found = []
    for text in _answers(ticket):
        if "covers this ticket" not in text.lower():
            continue
        for provider_id in _PROVIDER.findall(text):
            if provider_id not in found:
                found.append(provider_id)
    return found


def _seen_after(data, transport, chat, after_ms):
    path = data / (transport + "-seen.json.sqlite")
    if not path.exists():
        return False
    uri = path.as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
        row = db.execute(
            "SELECT 1 FROM events WHERE chat = ? AND phase = 'done' AND received > ? LIMIT 1",
            (chat, after_ms),
        ).fetchone()
    return row is not None


def _cited_on_outbox(data, transport, tenant, chat, ids):
    path = data / (transport + "-outbox.jsonl")
    if not path.exists():
        return []
    wanted = set(ids)
    found = []
    for row in _rows(path):
        mids = row.get("messageIds")
        if (row.get("tenantId") != tenant or row.get("chatId") != chat or row.get("live") is not True
                or row.get("delivery") is not True or not isinstance(mids, list)):
            continue
        for provider_id in mids:
            if provider_id in wanted and provider_id not in found:
                found.append(provider_id)
    return found


def _cited_chat_post(data, ticket, route, since):
    """A cited post from the assistant's own chat turn (e.g. guide.mjs --now).

    Those rows carry the provider's sentIds and no worker_updates receipt. Filing
    notes and questions don't count.
    """
    transport, chat = route
    path = data / (transport + "-outbox.jsonl")
    if not path.exists():
        return False
    answers = [(set(_PROVIDER.findall(text)), text) for text in _answers(ticket)
               if "covers this ticket" in text.lower()]
    for row in _rows(path):
        sent = row.get("sentIds")
        if (row.get("tenantId") != ticket["client_id"] or row.get("chatId") != chat
                or row.get("live") is not True or row.get("expectsAnswer")
                or _filing_note(row, ticket["ref"]) or not isinstance(sent, list)):
            continue
        cited = [text for ids, text in answers if ids.intersection(map(str, sent))]
        if cited and _ms(row["at"]) > since and _credits(row, ticket["ref"], cited):
            return True
    return False


def _plain(text):
    return " ".join(str(text).replace("\u2019", "'").split())


def _credits(row, ref, answers):
    """Whether an answer citing this post may count it for ref.

    The send path tags a post with the requests its turn filed or updated, which can
    miss the request the post answers. Crediting such a post takes an answer that names
    the tags it does carry and quotes the result, so the ticket history shows why.
    """
    tags = _tags(row)
    if ref in tags:
        return True
    return any(_names_and_quotes(tags, row.get("message") or "", text) for text in answers)


def _tags(row):
    return {tag for tag in (row.get("ticketRef"), *(row.get("ticketRefs") or [])) if tag}


def _names_and_quotes(tags, message, text):
    """One answer names every tag and quotes the post verbatim."""
    message = _plain(message)
    return (all(re.search(r"(?<![\w-])" + re.escape(tag) + r"(?![\w-])", text) for tag in tags)
            and any(_plain(quote) in message
                    for pattern in (_QUOTED, _STRAIGHT_QUOTED) for quote in pattern.findall(text)))


def _result_matches(data, *, chat, since, ids, final):
    path = data / "worker-updates.sqlite"
    if not path.exists():
        return False
    uri = path.as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
        if final is not None:
            query, args = "SELECT result FROM worker_updates WHERE result LIKE '%finalDelivery%'", ()
        else:
            query = "SELECT result FROM worker_updates WHERE " + " OR ".join("result LIKE ?" for _ in ids)
            args = tuple("%" + provider_id + "%" for provider_id in ids)
        for (raw,) in db.execute(query, args):
            result = json.loads(raw)
            mids = result.get("messageIds")
            if not (result.get("chatId") == chat and result.get("ok") is True and result.get("live") is True
                    and result.get("confirmedAt", 0) > since and isinstance(mids, list) and mids
                    and all(isinstance(mid, str) and mid.strip() for mid in mids)):
                continue
            if final is not None:
                expected = final
                if final["transport"] == "telegram":
                    # customer-updates.mjs binds a single photo to the
                    # provider ID and the reviewed preview in the same row.
                    sha = result.get("previewSha")
                    if (len(mids) != 1 or not re.fullmatch(r"[1-9][0-9]*", mids[0])
                            or type(result.get("sent")) is not int or result["sent"] != 1
                            or not isinstance(sha, str) or not re.fullmatch(r"[a-f0-9]{64}", sha)):
                        continue
                    expected = dict(final, previewSha=sha, messageId=mids[0])
                if result.get("finalDelivery") == expected:
                    return True
            elif any(provider_id in mids for provider_id in ids):
                return True
    return False


def _final_proof(data, ticket, request, route):
    transport, chat = route
    since = _since(ticket, data, transport, chat, honor_handoff=True)
    final = dict(tenantId=ticket["client_id"], transport=transport, ref=ticket["ref"])
    if _result_matches(data, chat=chat, since=since, ids=(), final=final):
        return True

    # Q2061, gateway/tal-tickets.mjs. Only final ticket updates can cross
    # chats. Keep original ownership and honor later handoffs in either chat.
    target = "tg:-5438178402"
    links = data / "telegram-links.json"
    preference = data / "tal-ticket-route"
    if (ticket["client_id"] != "tal-hayat-e49e0c"
            or not re.fullmatch(r"SITE-TAL-E49E0C-[1-9][0-9]*", ticket["ref"])
            or route != ("whatsapp", "120363430683147571@g.us")
            or route != (request.get("transport"), request.get("chatId"))
            or not preference.exists() or preference.read_text().strip() != target
            or not links.exists() or json.loads(links.read_text()).get(target) != ticket["client_id"]):
        return False
    since = max(since, _since(ticket, data, "telegram", target, honor_handoff=True))
    return _result_matches(data, chat=target, since=since, ids=(),
                           final=dict(final, transport="telegram"))


def _reconciled(data, ticket, request, route):
    ids = _provider_ids(ticket)
    if not ids:
        return False
    transport, chat = route
    since = _since(ticket, data, transport, chat, honor_handoff=False)
    if _cited_chat_post(data, ticket, route, since):
        return True
    cited = _cited_on_outbox(data, transport, ticket["client_id"], chat, ids)
    if not cited:
        return False
    return _result_matches(data, chat=chat, since=since, ids=cited, final=None)
