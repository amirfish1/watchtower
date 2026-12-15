"""Store-local close policy for customer requests filed through Eve."""
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import sqlite3


def _rows(path):
    with path.open(encoding="utf8") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def _ms(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000


def check_close(store, before, after):
    """Run at the SQLite write boundary, including accept, force and bulk closes."""
    tenant = before.get("client_id")
    if not tenant or before.get("status") == "closed" or after.get("status") != "closed":
        return
    policy = store.with_suffix(".eve-delivery.json")
    if not policy.exists():
        return
    ref = before["ref"]
    try:
        config = json.loads(policy.read_text())
        if tenant not in config["clients"]:
            return
        data = Path(config["data"])
        requests = [r for r in _rows(data / "requests.jsonl")
                    if r.get("tenantId") == tenant and (r.get("ticketRef") or "").split(":")[0] == ref]
        seed = data / "intake-seeds" / (tenant + ".json")
        if not requests and seed.exists():
            requests = [r for r in json.loads(seed.read_text())["requests"]
                        if r.get("tenantId") == tenant and (r.get("ticketRef") or "").split(":")[0] == ref]
        if requests and all(r.get("fromTeam") is True for r in requests):
            return
        if len(requests) == 1 and _confirmed(data, before, requests[0]):
            return
    except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error) as exc:
        raise ValueError(f"{ref}: cannot verify Eve delivery. Reconcile privately before closing.") from exc
    raise ValueError(f"{ref}: missing confirmed final customer delivery. Check the original chat and "
                     "receipt before any send. Use --final only for an authorized, verified result.")


def _confirmed(data, ticket, request):
    tenant, ref = ticket["client_id"], ticket["ref"]
    routes = []
    for channel in ("imessage", "whatsapp"):
        links = data / (channel + "-links.json")
        if links.exists():
            routes.extend((channel, chat) for chat, owner in json.loads(links.read_text()).items()
                          if owner == tenant)
    if request.get("chatId") or request.get("transport"):
        routes = [r for r in routes if r == (request.get("transport"), request.get("chatId"))]
    if len(routes) != 1:
        return False
    transport, chat = routes[0]
    since = _ms(ticket["created_at"])
    for event in ticket.get("history", []):
        if event.get("event") in ("close", "closed", "reopen", "reopened"):
            since = max(since, _ms(event["at"]))
    for row in _rows(data / (transport + "-outbox.jsonl")):
        if (row.get("tenantId") == tenant and row.get("chatId") == chat and row.get("handoff")
                and row.get("live") and ref in [row.get("ticketRef"), *(row.get("ticketRefs") or [])]):
            since = max(since, _ms(row["at"]))
    uri = (data / "worker-updates.sqlite").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
        for (raw,) in db.execute("SELECT result FROM worker_updates WHERE result LIKE '%finalDelivery%'"):
            result = json.loads(raw)
            ids = result.get("messageIds")
            if (result.get("finalDelivery") == dict(tenantId=tenant, transport=transport, ref=ref)
                    and result.get("chatId") == chat and result.get("ok") is True and result.get("live") is True
                    and result.get("confirmedAt", 0) > since and isinstance(ids, list) and ids
                    and all(isinstance(i, str) and i.strip() for i in ids)):
                return True
    return False
