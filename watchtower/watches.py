"""Permanent registered checks attached to CLOSED tickets, never waiting work.

Checks emit JSON: status=pass|fail|pending, real_data=true for a real pass,
and evidence. A successful empty/fixture-only run cannot clear owner attention.
The scheduler runs checks; no result reopens the original ticket.
"""
from __future__ import annotations

import ast
import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import shlex
import subprocess
import time

from . import storage


def _path():
    # A custom queue store is a separate environment, including in tests.
    override = os.environ.get("WATCHTOWER_STORE")
    if override:
        return Path(override).expanduser().absolute().with_suffix(".watches.json")
    return storage.data_dir() / "watches.json"


def _load():
    path = _path()
    return json.loads(path.read_text()) if path.exists() else {"checks": {}, "bindings": {}}


def _save(data):
    path = _path()
    with storage.atomic_destination(path) as tmp:
        # Compact on purpose: ``indent`` disables the C encoder, and this file
        # (~10 MB) is rewritten for every receipt (WT-196).
        tmp.write_text(json.dumps(data, separators=(",", ":")) + "\n")


def _lock():
    return storage.file_lock(_path().with_suffix(".lock"))


def inventory(*, open_only=False, include_closed_local=False):
    """Read current raw metadata without usage conversion or network calls.

    The daemon's existing poller owns GitHub freshness. Missing/stale coverage
    is explicit; historical prose snapshots cannot masquerade as live state.
    Landing rechecks can include closed local rows to resolve commit citations.
    """
    from . import queue as q, config, github_backend as gh, github_pipeline
    projects = config.all_queues()
    github = {p: cfg for p, cfg in projects.items()
              if isinstance(cfg, dict) and cfg.get("backend") == "github"}
    items = {it["ref"]: it for it in q._load_unlocked(readonly=True)["items"]
             if it.get("project") not in github
             and (not open_only or include_closed_local or it.get("status") != "closed")}
    cache = gh._read_persisted_list_cache()
    coverage = []
    for project, cfg in github.items():
        repo = cfg.get("github_repo") or ""
        labels = config.github_queues_for_repo(repo)
        for state in (("open",) if open_only else ("open", "closed")):
            entry = cache.get(f"{repo}:{state}") or {}
            age = time.time()-float(entry.get("at") or 0)
            coverage.append(dict(source=f"{repo}:{state}", missing="data" not in entry,
                                 stale=bool(entry.get("stale")) or age > gh._persisted_list_ttl_s()))
            for raw in entry.get("data") or []:
                names = {v.get("name", "") for v in raw.get("labels") or [] if isinstance(v, dict)}
                if len(labels) > 1:
                    if config.is_catch_all(project):
                        if names.intersection(config.sibling_queue_labels(project, repo)):
                            continue
                    elif config.queue_label(project) not in names:
                        continue
                body, meta = gh._split_body(str(raw.get("body") or ""))
                issue_state = str(raw.get("state") or "").upper()
                meta = gh._issue_metadata_for_state(meta, issue_state)
                ref = f"{project}-{raw['number']}"
                item = dict(meta, ref=ref, project=project, github_repo=repo, number=raw['number'],
                                  title=raw.get("title") or "",
                                  created_at=raw.get("createdAt"), closed_at=raw.get("closedAt"),
                                  updated_at=raw.get("updatedAt") or meta.get("updated_at"),
                                  status=("closed" if issue_state == "CLOSED" else
                                          "awaiting_release" if meta.get("release_wait") else
                                          "in_progress" if meta.get("claimed_by") or "watchtower:in-progress" in names else "open"),
                                  resolution={"watches": meta.get("resolution_watches") or []})
                # Local parking/review owns claim release even while GitHub
                # retains the original claim metadata and in-progress label.
                if open_only:
                    item["text"] = body
                if covered := _next_ci_report(body):
                    item["next_ci"] = covered
                items[ref] = github_pipeline.overlay(item)
    return list(items.values()), coverage


def _validate_evidence_rule(spec):
    # Cadence and evidence cohort durations are fine; a calendar is not proof.
    text = " ".join(str(spec.get(k) or "") for k in ("schedule", "command"))
    if re.search(r"pass(?:es|ing)?\s+(?:only\s+)?(?:after|on|at|not before)\s+[\"\']?\d{4}-\d{2}-\d{2}(?!\d)|"
                 r"original\s+24\s*h(?:our)?\s+window", text, re.I):
        raise ValueError("watch must pass on evidence, not a date-keyed pass condition")


def register(name, *, command, cwd, where, schedule, queue, every=300,
             replace=False, reason=""):
    from . import config
    if not re.fullmatch(r"[a-zA-Z0-9][\w.-]{0,99}", name):
        raise ValueError("watch name must be 1-100 letters, digits, dots, underscores or hyphens")
    if not all(isinstance(v, str) and v.strip() for v in (command, cwd, where, schedule, queue)):
        raise ValueError("watch needs command, cwd, where, schedule and failure queue")
    if not Path(cwd).is_dir() or not 60 <= int(every) <= 86400:
        raise ValueError("watch needs an existing cwd and a cadence of 60-86400 seconds")
    if config.backend(queue) == "github":
        raise ValueError("watch failure queue must be local so filing has atomic deduplication")
    spec = dict(name=name, command=command, cwd=str(Path(cwd).resolve()), where=where,
                schedule=schedule, queue=queue, every=int(every))
    _validate_evidence_rule(spec)
    spec["revision"] = hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()
    with _lock():
        data = _load()
        old = data["checks"].get(name)
        if old and old != spec:
            if not replace or not reason.strip():
                raise ValueError("registered check is immutable; replacement needs --replace --reason")
            data.setdefault("revisions", {}).setdefault(name, []).append(
                dict(spec=old, reason=reason, replaced_at=time.time()))
            for bound in data["bindings"].values():
                if bound["spec"]["name"] == name:
                    bound.setdefault("receipt_history", []).append(dict(
                        spec=bound["spec"], last=bound["last"],
                        first_real_pass=bound.get("first_real_pass", "")))
                    bound.update(spec=dict(spec, origin=bound["spec"]["origin"]),
                                 last={}, first_real_pass="", episode=bound.get("episode", 0) + 1,
                                 failure_ref="", cleared_failure_ref="",
                                 pending_after_failure=False)
        data["checks"][name] = spec
        data.setdefault("registered_at", {}).setdefault(name, time.time())
        _save(data)
    return spec


def revision_registered_at(data, name):
    """When the check's CURRENT revision was registered, or None.

    A replacement resets every binding's receipt, so a not-yet-run revision
    is timed from its replacement, not the first registration (OPS-1099).
    """
    revisions = data.get("revisions", {}).get(name) or []
    return max([r.get("replaced_at") or 0 for r in revisions]
               + [data.get("registered_at", {}).get(name) or 0]) or None


def snapshots(names, ref):
    """Resolve close evidence without importing remote execution authority."""
    with _lock():
        data = _load()
    checks = data["checks"]
    names = list(dict.fromkeys(names))
    missing = [name for name in names if name not in checks]
    if missing:
        remote_matches = {name: [] for name in missing}
        unavailable = []
        for host, source in data.get("sources", {}).items():
            remote, warning = _source_data(host, source)
            if warning:
                unavailable.append(host)
                continue
            for name in missing:
                spec = remote["checks"].get(name)
                if not spec:
                    continue
                # A machine-local close cannot start an unbound remote check.
                # Require a receipt for the current revision on its host.
                if any(_same_spec(binding["spec"], spec) and
                       binding.get("last", {}).get("status") in ("pending", "pass", "fail")
                       for binding in remote["bindings"].values()):
                    remote_matches[name].append((host, spec))
        checks = dict(checks)
        for name, matches in remote_matches.items():
            if len(matches) > 1:
                hosts = ", ".join(host for host, _ in matches)
                raise ValueError(f"watch {name!r} has multiple verified sources: {hosts}")
            if not matches:
                suffix = f"; unavailable sources: {', '.join(unavailable)}" if unavailable else ""
                raise ValueError(f"watch {name!r} is not registered locally or verified on a configured source{suffix}")
            checks[name] = matches[0][1]
    for name in names:
        _validate_evidence_rule(checks[name])
    return [dict(checks[name], origin=ref) for name in names]


def _same_spec(snapshot, spec):
    return {k: v for k, v in snapshot.items() if k != "origin"} == spec


def _trusted_spec(data, snapshot):
    """Only locally authorized specs execute; inherited origin is attribution."""
    name = snapshot.get("name")
    current = data["checks"].get(name)
    candidates = [current] + [r["spec"] for r in data.get("revisions", {}).get(name, [])]
    return current if current and any(_same_spec(snapshot, spec) for spec in candidates) else None


def sync(items):
    """Recover bindings from durable closes, including inherited duplicate closes."""
    with _lock():
        data = _load()
        for item in items:
            if item.get("status") != "closed":
                continue
            resolution = item.get("resolution")
            for snapshot in (resolution.get("watches") or []) if isinstance(resolution, dict) else []:
                registered = _trusted_spec(data, snapshot)
                if not registered:
                    continue
                spec = dict(registered, origin=item["ref"])
                key = item["ref"] + ":" + spec["name"]
                if key not in data["bindings"]:
                    # The same check already ran for a sibling; inherit that
                    # receipt instead of inventing a second execution clock.
                    peers = [b for b in data["bindings"].values()
                             if b["spec"]["revision"] == spec["revision"]]
                    peer = max(peers, key=lambda b: b.get("last", {}).get("at", 0), default={})
                    data["bindings"][key] = dict(spec=spec, attached_at=item.get("closed_at"),
                                                last=peer.get("last", {}),
                                                first_real_pass=peer.get("first_real_pass", ""),
                                                episode=peer.get("episode", 0),
                                                failure_ref=peer.get("failure_ref", ""),
                                                pending_after_failure=peer.get("pending_after_failure", False))
                    if "cleared_failure_ref" in peer:
                        data["bindings"][key]["cleared_failure_ref"] = peer["cleared_failure_ref"]
                data["bindings"][key]["origin_item"] = {
                    k: item[k] for k in ("ref", "project", "title", "created_at", "status") if k in item}
                # A repair can age out of the inventory while its watch keeps running.
                if item.get("source") == "wt-watch" and "failure_fingerprints" in item.get("note", ""):
                    data["bindings"][key]["origin_item"].update(source="wt-watch", note=item["note"])
        _save(data)
        return data


def add_source(host, registry, *, user=''):
    """Authorize metadata reads only. Remote specs never enter ``checks``."""
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.@-]*", host):
        raise ValueError("source host must be an SSH host or alias")
    if not registry.startswith("/") or "\n" in registry:
        raise ValueError("source registry must be an absolute path")
    if user and not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_.-]*", user):
        raise ValueError("source user must be a service account name")
    spec = dict(registry=registry, **({"user": user} if user else {}))
    with _lock():
        data = _load()
        data.setdefault("sources", {})[host] = spec
        _save(data)
    return dict(host=host, **spec)


def _source_data(host, source):
    """Read an explicitly authorized registry with a bounded, cached SSH read."""
    now = time.time()
    cache = source.get("cache") or {}
    if now - source.get("attempted_at", 0) >= 60:
        try:
            command = "cat -- " + shlex.quote(source["registry"])
            if user := source.get("user"):
                # The SSH login may not be able to read the daemon's private registry.
                command = "sudo -n -u " + shlex.quote(user) + " -- " + command
            proc = subprocess.run(
                ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=3", host, command],
                capture_output=True, text=True, timeout=5)
            if proc.returncode:
                raise ValueError(f"SSH registry read exited {proc.returncode}")
            remote = json.loads(proc.stdout)
            if not isinstance(remote, dict) or not all(
                    isinstance(remote.get(k), dict) for k in ("checks", "bindings")):
                raise ValueError("invalid watch registry")
            # No source chaining or receipt histories in the local cache.
            cache = {k: remote.get(k, {}) for k in ("checks", "revisions", "registered_at")}
            cache["bindings"] = {
                key: {k: binding[k] for k in ("spec", "last", "first_real_pass", "attached_at")
                      if k in binding}
                for key, binding in remote["bindings"].items()
                if isinstance(binding, dict) and isinstance(binding.get("spec"), dict)
            }
            source.update(cache=cache, fetched_at=now, error="")
        except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
            source["error"] = str(exc)
        source["attempted_at"] = now
        with _lock():
            current = _load()
            # A concurrent source edit must not be overwritten.
            target = current.get("sources", {}).get(host)
            if target and (target["registry"], target.get("user")) == (source["registry"], source.get("user")):
                target.update(source)
                _save(current)
    warning = ""
    if source.get("error") or not source.get("fetched_at"):
        warning = f"Watch source {host} unavailable; cached metadata may be stale: {source.get('error', 'not fetched')}"
    return cache, warning


def _owner_candidates(data, items, *, remote=False):
    candidates = {k: dict(b) for k, b in data["bindings"].items()}
    for item in items:
        if item.get("status") != "closed":
            continue
        resolution = item.get("resolution")
        for snapshot in (resolution.get("watches") or []) if isinstance(resolution, dict) else []:
            trusted = _trusted_spec(data, snapshot)
            if remote and not trusted:
                continue
            spec = dict(trusted or snapshot, origin=item["ref"])
            key = item["ref"] + ":" + spec["name"]
            if key not in candidates:
                candidates[key] = dict(spec=spec, attached_at=item.get("closed_at"), last={})
    # Old existing duplicate bindings can predate receipt fan-out. An identical
    # registered revision has one execution clock even before the next sync.
    for bound in candidates.values():
        revision = bound["spec"].get("revision")
        peers = [b for b in data["bindings"].values()
                 if revision and b["spec"].get("revision") == revision
                 and {k: v for k, v in b["spec"].items() if k != "origin"}
                 == {k: v for k, v in bound["spec"].items() if k != "origin"}]
        peer = max(peers, key=lambda b: b.get("last", {}).get("at", 0), default={})
        if peer.get("last", {}).get("at", 0) > bound.get("last", {}).get("at", 0):
            bound.update(last=peer["last"], first_real_pass=peer.get("first_real_pass", ""))
    return candidates


def owner_rows(items, project="", *, source_warnings=None):
    """Read-only watch projection; remote metadata cannot authorize execution."""
    data = _load()
    candidates = _owner_candidates(data, items)
    for host, source in data.get("sources", {}).items():
        remote, warning = _source_data(host, source)
        if warning and source_warnings is not None:
            source_warnings.append(warning)
        if not remote:
            continue
        for key, bound in _owner_candidates(remote, items, remote=True).items():
            # A local registration owns its own clock; remote sources only
            # replace historical issue snapshots for remotely registered checks.
            if bound["spec"]["name"] in data["checks"]:
                continue
            candidates[key] = dict(bound, source_host=host, source_warning=warning,
                                   registered_at=revision_registered_at(remote, bound["spec"]["name"]))
    rows = []
    for bound in candidates.values():
        spec = bound["spec"]
        if project:
            from .queue import _project_from_ident
            if _project_from_ident(spec["origin"]) != project:
                continue
        last = bound.get("last") or {"status": "not-run"}
        if bound.get("first_real_pass") and last["status"] not in ("error", "fail") and not bound.get("source_warning"):
            continue
        registered = bound.get("registered_at") or revision_registered_at(data, spec["name"])
        if not registered:
            try:
                registered = dt.datetime.fromisoformat(bound.get("attached_at", "").replace("Z", "+00:00")).timestamp()
            except (ValueError, AttributeError, TypeError):
                registered = None
        overdue = bool(last["status"] == "not-run" and registered is not None
                       and time.time() - registered >= 2 * spec["every"])
        rows.append(dict(ref=spec["origin"], check=spec["name"], command=spec["command"],
                         where=spec["where"], schedule=spec["schedule"], last=last,
                         overdue=overdue, source_host=bound.get("source_host", ""),
                         warning="; ".join(filter(None, [
                             "OVERDUE: never ran after two intervals" if overdue else "",
                             bound.get("source_warning", "")]))))
    return rows


_TIMEOUT_EVIDENCE = "check exceeded 30 seconds"
# One timeout may only mean the host was overloaded, so it files nothing until
# the check times out again. A slow cadence must not delay that second look.
TIMEOUT_RETRY_S = 300
# A timeout on a starved host says nothing about the check, so it keeps being
# retried while the overload lasts. The cap keeps a permanently busy host from
# hiding a check that really hangs (WT-185).
OVERLOAD_RETRY_MAX_S = 2 * 3600


# A check that bounds its own subprocess dies with this uncaught exception. It
# is the same signal as the runner's limit, only sooner (OPS-2302).
_OWN_TIMEOUT_EVIDENCE = "check hit its own subprocess timeout: "
_OWN_TIMEOUT = re.compile(r"TimeoutExpired: Command .* timed out after \S+ seconds", re.S)


def _timed_out(result):
    evidence = str(result.get("evidence"))
    return result.get("status") == "error" and (
        evidence == _TIMEOUT_EVIDENCE or evidence.startswith(_OWN_TIMEOUT_EVIDENCE))


def _own_timeout(returncode, err):
    """The exception that ended a Python check, if it was a subprocess timeout."""
    if returncode != 1 or "Traceback (most recent call last):" not in err:
        return ""
    _, newline, last = err.rpartition("\nsubprocess.TimeoutExpired: ")
    last = "TimeoutExpired: " + last.strip()
    return last if newline and _OWN_TIMEOUT.fullmatch(last) else ""


def _overloaded(*samples):
    from .spawn_pacing import LOAD_PER_CORE
    cpus = max(1, os.cpu_count() or 1)
    return any((sample["load_1m"] or 0) / cpus >= LOAD_PER_CORE for sample in samples)


def _retry_timeout_since(result, previous):
    """When this run of timeouts began if it needs another look, else None."""
    if not _timed_out(result):
        return None
    if not _timed_out(previous):
        return result["at"]
    if not previous.get("retry_timeout"):
        return None  # Already filed; back to the normal cadence.
    since = previous.get("timeout_since", previous["at"])
    if result.get("overloaded") and result["at"] - since < OVERLOAD_RETRY_MAX_S:
        return since
    return None


def _execute(spec):
    try:
        proc = subprocess.Popen(spec["command"], shell=True, cwd=spec["cwd"],
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True, start_new_session=True)
    except OSError as exc:
        return dict(status="error", real_data=False,
                    evidence=f"cannot start registered check: {type(exc).__name__}")
    try:
        out, err = proc.communicate(timeout=30)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        # A detached descendant may still own the write end of either pipe.
        # A timeout receipt does not need the abandoned output.
        proc.stdout.close()
        proc.stderr.close()
        try:
            proc.wait(timeout=1)
        except subprocess.TimeoutExpired:
            pass
        return dict(status="error", real_data=False, evidence=_TIMEOUT_EVIDENCE)
    try:
        try:
            result = json.loads(out.strip().splitlines()[-1])
        except ValueError:
            result = json.loads(out)  # one pretty-printed object (jq without -c)
        if result.get("status") not in ("pass", "fail", "pending") or not result.get("evidence"):
            raise ValueError("missing status/evidence")
    except (ValueError, IndexError, AttributeError):
        own_timeout = _own_timeout(proc.returncode, err)
        if own_timeout:
            return dict(status="error", real_data=False,
                        evidence=_OWN_TIMEOUT_EVIDENCE + own_timeout[-1500:])
        return dict(status="error", real_data=False,
                    evidence=f"invalid check receipt (exit {proc.returncode}): {(err or out)[-1500:]}")
    if proc.returncode and result["status"] == "pass":
        return dict(status="error", real_data=False, evidence="nonzero exit cannot report pass")
    if result["status"] == "pass" and result.get("real_data") is not True:
        result["status"] = "pending"
    return {k: result.get(k) for k in ("status", "real_data", "evidence")}


_FAILURE_FOOTER = "\nInvestigate this regression; do not reopen or park the original."
_CI_FAILURE_FOOTER = "\nInvestigate this CI failure; keep the watch origins closed."


def _real_pending(result):
    return result.get("status") == "pending" and result.get("real_data") is True


def _new_failure_evidence(previous, evidence):
    """Compare against the diagnostic actually filed, even for old bindings."""
    _, marker, filed = previous.get("note", "").partition("\nEvidence: ")
    if not marker:
        return False
    evidence = str(evidence)
    if filed.endswith("…"):  # Queue note clipping preserves a known prefix.
        return not any((evidence + footer).startswith(filed[:-1])
                       for footer in (_FAILURE_FOOTER, _CI_FAILURE_FOOTER))
    return _strip_failure_footer(filed).strip() != evidence.strip()


_VOLATILE_TIME = re.compile(r"\d{4}-\d\d-\d\d(?:[T ]\d\d:\d\d(?::\d\d(?:\.\d+)?)?(?:Z|[+-]\d\d:?\d\d)?)?")
_VOLATILE_NUMBER = re.compile(r"(?<![\w.])-?\d+(?:\.\d+)?(?![\w.])")


def _mask_volatile(text):
    return _VOLATILE_NUMBER.sub("#", _VOLATILE_TIME.sub("@", text))


def _document_probes(evidence):
    documents = evidence.get("documents") if isinstance(evidence, dict) else None
    probes = documents.get("probes") if isinstance(documents, dict) else None
    return probes if isinstance(probes, dict) else {}


def _slow_boot_rows(evidence, group, rows):
    """Keep slow samples and unknowns in mixed diagnostic rankings."""
    def budget(name):
        section = evidence.get(name)
        value = section.get("p95_budget_ms") if isinstance(section, dict) else None
        return value if type(value) in (float, int) and value > 0 else None

    limits = [budget("all")]
    if group in ("warm", "documents", "service_worker"):
        limits.append(budget("warm"))
    limits = [limit for limit in limits if limit is not None]
    if not limits:
        return rows

    def passing(row):
        if not isinstance(row, dict) or type(row.get("ms")) not in (float, int):
            return False
        if group == "service_worker":
            threshold = evidence[group].get("delay_threshold_ms")
            sw = row.get("sw_ms")
            if (type(threshold) not in (int, float) or type(sw) not in (int, float)
                    or not 0 <= sw < threshold):
                return False
        recent = row.get("recent_sessions_ms")
        return row["ms"] <= min(limits) and (
            recent is None or (type(recent) in (float, int)
                               and recent <= (budget("recent_sessions") or 0)))

    return sorted((row for row in rows if not passing(row)),
                  key=lambda row: str(row.get("boot_id")) if isinstance(row, dict) else "")


def _boot_digest(evidence, *, include_passing=False, version=3):
    """Keep a comparison key before the note cap, without editing the receipt."""
    diagnostic = copy.deepcopy(evidence)
    if not include_passing and isinstance(diagnostic, dict):
        rankings = {"warm": "slowest", "cold": "slowest"}
        if version >= 3:
            # Every network_bound.boots row counts toward the failure share.
            rankings.update(documents="large_transfers", service_worker="slowest")
        for group, field in rankings.items():
            section = diagnostic.get(group)
            if isinstance(section, dict) and isinstance(section.get(field), list):
                section[field] = _slow_boot_rows(diagnostic, group, section[field])
                # The last passing navigation expiring changes max_ms to None.
                if group == "service_worker" and not section[field] and "max_ms" in section:
                    section["max_ms"] = None
    for probe in _document_probes(diagnostic).values():
        if not isinstance(probe, dict) or probe.get("status") != "pass":
            continue
        pair = probe.get("pair")
        if isinstance(pair, dict):
            for key in ("initial", "repeated"):
                response = pair.get(key)
                if isinstance(response, dict) and isinstance(response.get("etag"), str):
                    response["etag"] = "<etag>"
    return hashlib.sha256(_mask_volatile(str(diagnostic)).encode()).hexdigest()


# Old alerts contain only a (possibly truncated) Python repr. Limit matching
# to the flat initial/repeated response records inside a passing probe pair.
_PASS_PAIR = re.compile(
    r"'status': 'pass', 'pair': \{'initial': \{[^{}]*(?:\}, 'repeated': \{[^{}]*)?")
_ETAG = re.compile(r"'etag': '(?:\\.|[^'\\])*(?:'|$)")


# The original digest included the whole ranking. Recover complete lists
# even when the note was clipped later, then verify the *entire* old hash
# with just the equivalent rankings restored (including unseen probes).
_BOOT_RANKING = re.compile(r"'(warm|cold)': \{[^{}]*?'slowest': (\[[^\]]*\])")


def _restore_boot_rankings(filed, evidence):
    restored = copy.deepcopy(evidence)
    for match in _BOOT_RANKING.finditer(filed):
        group = match[1]
        section = restored.get(group)
        if not isinstance(section, dict) or not isinstance(section.get("slowest"), list):
            continue
        try:
            old = ast.literal_eval(match[2])
        except (SyntaxError, ValueError, RecursionError):
            continue
        current = section["slowest"]
        if (_mask_volatile(str(_slow_boot_rows(evidence, group, old))) ==
                _mask_volatile(str(_slow_boot_rows(evidence, group, current)))):
            section["slowest"] = old
    return restored


def _legacy_boot_text(text):
    before, marker, rest = text.partition("'documents': {'probes': {")
    if not marker:
        return text
    # Closing braces for the repeated response, pair, probe and probes map.
    probes, end, after = rest.partition("}}}}")
    probes = _PASS_PAIR.sub(lambda m: _ETAG.sub("'etag': '<etag>'", m[0]), probes)
    return before + marker + probes + end + after


def _without_expired_network_boots(old, current):
    """Compare directionally. A digest alone cannot distinguish expiry from replacement."""
    def complete_group(receipt):
        group = receipt.get("network_bound") if isinstance(receipt, dict) else None
        if not isinstance(group, dict):
            return None
        rows, n = group.get("boots"), group.get("n")
        total, share = group.get("of"), group.get("fail_share")
        # CCC reports only the top five. Never infer expiry from a partial
        # ranking or suppress changes on either side of a network failure.
        if (not isinstance(rows, list) or type(n) is not int or n != len(rows)
                or type(total) is not int or total <= 0 or n > total
                or type(share) not in (int, float) or not 0 < share <= 1
                or (n >= 3 and n > share * total)
                or any(not isinstance(row, dict) or not row.get("boot_id") for row in rows)):
            return None
        return group

    before, after = complete_group(old), complete_group(current)
    if not before or not after or before["n"] <= after["n"]:
        return old
    expired = [row for row in before["boots"] if row not in after["boots"]]
    retained = [row for row in before["boots"] if row in after["boots"]]
    if retained != after["boots"] or _slow_boot_rows(old, "network_bound", expired):
        return old
    return dict(old, network_bound=dict(before, boots=after["boots"]))


def _material_change(previous, evidence):
    """New evidence for a closed alert, ignoring rolling counts and times.

    A check that stays red after its alert closes re-alerts only when its
    diagnostic changes in kind (a new row id, status, key or message), not
    when a sample count, latency or window timestamp moves (WT-125).
    """
    _, marker, filed = previous.get("note", "").partition("\nEvidence: ")
    if not marker:
        return False
    key = re.search(r"^Boot diagnostic: (v[23]:)?([0-9a-f]{64})$", previous["note"], re.M)
    if key:
        if key[1]:
            version = int(key[1][1])
            if key[2] == _boot_digest(evidence, version=version):
                return False
            # Only migrate or discount expiry when the full body verifies
            # against its original version, even if the note was clipped.
            body = (previous.get("text") or previous["note"]).partition("\nEvidence: ")[2]
            try:
                old = ast.literal_eval(body.partition("\n")[0])
            except (SyntaxError, ValueError, RecursionError):
                old = None
            if not isinstance(old, dict) or _boot_digest(old, version=version) != key[2]:
                return True
            return _boot_digest(_without_expired_network_boots(old, evidence)) != _boot_digest(evidence)
        if not isinstance(evidence, dict):
            return True
        restored = _restore_boot_rankings(filed, evidence)
        return key[2] != _boot_digest(restored, include_passing=True)
    if probes := _document_probes(evidence):
        clipped = filed.endswith("…")
        # A legacy prefix cannot establish coverage of a failure past the cut.
        if clipped and any(isinstance(probe, dict) and probe.get("status") == "fail"
                           and f"{name!r}: {{'status': 'fail'" not in filed
                           for name, probe in probes.items()):
            return True
        filed = _legacy_boot_text(filed.removesuffix("…")) + ("…" if clipped else "")
        evidence = _legacy_boot_text(str(_restore_boot_rankings(filed, evidence)))
    evidence = _mask_volatile(str(evidence).strip())
    if filed.endswith("…"):  # Drop the clipped token: a cut number masks differently.
        prefix = re.sub(r"[\w.:+-]*$", "", filed[:-1])
        return not evidence.startswith(_mask_volatile(prefix))
    return _mask_volatile(_strip_failure_footer(filed).strip()) != evidence


def _strip_failure_footer(text):
    return text.removesuffix(_FAILURE_FOOTER).removesuffix(_CI_FAILURE_FOOTER)


def _startup_failures(evidence):
    """Return startup observations keyed by the ticket and first worker."""
    if not isinstance(evidence, str):
        return {}
    try:
        receipt = json.loads(evidence)
    except ValueError:
        return {}
    rows = receipt.get("slow_or_unclaimed") if isinstance(receipt, dict) else None
    if not isinstance(rows, list) or not all(
            isinstance(row, dict) and all(isinstance(row.get(k), str) and row[k]
                                          for k in ("ref", "worker")) for row in rows):
        return {}
    return {(row["ref"], row["worker"]): row for row in rows}


def _should_rearm(previous, evidence, pending_after_failure, startup_failures):
    if startup_failures:
        _, _, filed = previous.get("note", "").partition("\nEvidence: ")
        prior_failures = _startup_failures(_strip_failure_footer(filed))
        if prior_failures:
            # Healthy samples roll in and out, and a missing claim can arrive
            # late. Neither is evidence of another failed launch.
            return bool(startup_failures.keys() - prior_failures.keys())
    if pending_after_failure and _document_probes(evidence):
        return _material_change(previous, evidence)
    return ((pending_after_failure and _new_failure_evidence(previous, evidence)) or
            (previous.get("status") == "closed" and _material_change(previous, evidence)))


def _execution_key(spec):
    """What a check actually executes and where its failures are filed.

    Differently named registrations of one command are one check: they run
    once per tick and file one ticket per regression (WT-120: six identical
    startup watches each re-filed the same already-fixed sample). ``where`` is
    a label for people and ``every`` only sets the shared cadence, so neither
    separates checks (WT-221: three wordings of one host filed one failed
    release three times).
    """
    return tuple(spec.get(k) for k in ("command", "cwd", "queue"))


_ACTIONS_RUN = re.compile(r"https://github\.com/([\w.-]+/[\w.-]+)/actions/runs/([1-9][0-9]*)",
                          re.ASCII)
_CI_INCIDENT_PREFIX = "watch-ci:"
_CI_RUN_PREFIX = _CI_INCIDENT_PREFIX + "run:"
_BYM_CI_COMMAND = re.compile(r"\bbym_hosted_next_test_watch\.py\b")
# Only the exact report on the newest next run: no --run-id, --startup or shell syntax.
_NEXT_CI_COMMAND = re.compile(
    r"(?:env(?: -u \w+)* )?python3(?: -I)? (/[\w./+-]*/bym_hosted_next_test_watch\.py)"
    r"((?: --full-ci)?(?: --commit [0-9a-f]{40})(?: --full-ci)?)", re.ASCII)
_STARTUP_COMMAND = re.compile(r"(?:^|\s)-m\s+watchtower\.startup_check(?:\s|$)")
WATCH_LINK_WORKER = "watchtower-watch"
_WATCH_FAILURE_PREFIX = "Registered check "


def _next_ci_key(spec):
    """The question a hosted next CI check asks once its commit has passed.

    Every later next run contains that commit, so all such checks report the
    same newest run whatever commit they name (WT-192: 145 of them ran 650
    times an hour). Before its first pass a check still runs on its own,
    because the newest run may not contain its commit yet.
    """
    command = _NEXT_CI_COMMAND.fullmatch(spec["command"])
    if not command:
        return None
    return "next-ci", command[1], "--full-ci" in command[2], spec["queue"]


def _hosted_ci_run(evidence):
    if not isinstance(evidence, dict):
        return None
    url, attempt = evidence.get("url"), evidence.get("attempt")
    run = _ACTIONS_RUN.fullmatch(url) if isinstance(url, str) else None
    if run and type(attempt) is int and attempt > 0:
        return run[1].lower(), run[2], attempt
    return None


def _hosted_ci_key(evidence):
    """Validate each report format, then share one investigation per run attempt."""
    run = _hosted_ci_run(evidence)
    if not run:
        return ""
    # The hosted CI producer reports either full job coverage or the
    # narrower Cloud unit-tests receipt plus the hosted test jobs.
    if "conclusion" in evidence:
        checks = evidence.get("checks")
    elif {"cloud_job", "cloud_unit_tests"} <= evidence.keys():
        checks = evidence.get("test_jobs")
    else:
        return ""
    if not isinstance(checks, dict) or not checks or not all(
            isinstance(check, str) and check.strip() for check in checks):
        return ""
    return _CI_RUN_PREFIX + hashlib.sha256(json.dumps(run).encode()).hexdigest()


# BookYourMat's release guard files its own GitHub issue for a red next run.
# Its body starts with this key and names the run (scripts/ship-next-to-main.sh).
_NEXT_CI_KEY = re.compile(r"^bymops-key: next-ci:([0-9a-f]{40})[ \t]*\r?$", re.MULTILINE)


def _next_ci_report(body):
    key = _NEXT_CI_KEY.search(body)
    if not key:
        return None
    run = _ACTIONS_RUN.search(body)
    return dict(sha=key[1], run=run[2] if run else "")


def _next_ci_cover(items, evidence):
    """The guard's ticket for this run or commit, open ones first (WT-191).

    A closed ticket cannot speak for a later re-run of the same workflow run.
    """
    run = _hosted_ci_run(evidence)
    if not run:
        return None
    covers = [i for i in items if (report := i.get("next_ci"))
              and str(i.get("github_repo") or "").lower() == run[0]
              and (report["run"] == run[1] or report["sha"] == evidence.get("sha"))
              and (i.get("status") != "closed" or run[2] == 1)]
    return min(covers, default=None, key=lambda i: (
        i.get("status") == "closed", i["next_ci"]["run"] != run[1], -i["number"]))


def _record_ci_observation(q, cover, evidence, names):
    """Put this run attempt's result on the guard's ticket, once."""
    marker = f"WatchTower's CI watch also saw {evidence['url']} attempt {evidence['attempt']} fail."
    failure = q.get(cover["ref"])
    if failure is None:
        raise ValueError(f"{cover['ref']} disappeared")
    if any(event.get("event") == "comment" and str(event.get("text") or "").startswith(marker)
           for event in failure.get("history", [])):
        return failure
    checks = evidence.get("checks" if "conclusion" in evidence else "test_jobs") or {}
    failed = ", ".join(sorted(f"{job}={state}" for job, state in checks.items()
                              if state not in ("success", "neutral", "skipped"))) or "not reported"
    return q.comment(cover["ref"], f"{marker} No separate OPS ticket was filed.\n"
                     f"Failed jobs: {failed}\nCheck: {names}", by="system") or failure


def _alert_ci_evidence(item):
    """Run identity of an alert filed under a validated run key, even if clipped."""
    if item.get("source") != "wt-watch" or not str(item.get("dedupe_key") or "").startswith(_CI_RUN_PREFIX):
        return None
    filed = item.get("note", "").partition("\nEvidence: ")[2]
    url = _ACTIONS_RUN.search(filed)
    attempt = re.search(r"'attempt': ([1-9][0-9]*)", filed)
    sha = re.search(r"'sha': '([0-9a-f]{40})'", filed)
    if not url or not attempt:
        return None
    return dict(url=url[0], attempt=int(attempt[1]), sha=sha[1] if sha else "")


def _pair_ci_tickets(q, items):
    """Join an OPS alert and a guard ticket filed for the same run (WT-191).

    The guard can file second, so filing-time checks alone leave a pair. An
    alert nobody works follows the guard's ticket. When the alert already has
    a worker, the guard's ticket waits for it instead. Each step is recorded,
    so a pair is touched only when its state changes.
    """
    from .dependencies import local_host
    covers = [i for i in items if i.get("next_ci")]
    if not covers:
        return
    live = any(i.get("status") != "closed" for i in covers)
    done = _load().get("ci_pairs", {})
    seen = {}
    for alert in items:
        if alert.get("duplicate_of") or (alert.get("status") == "closed" and not live):
            continue
        evidence = _alert_ci_evidence(alert)
        cover = _next_ci_cover(covers, evidence) if evidence else None
        if not cover or (alert["status"] == cover["status"] == "closed"):
            continue
        ref, target = alert["ref"], cover["ref"]
        if any(event.get("event") in ("duplicate_clear", "duplicate_release")
               for event in alert.get("history", [])):
            continue  # Someone, or an unproven close, made this alert independent.
        idle = (alert["status"] == "open" and not alert.get("needs_input") and not alert.get("parked"))
        if idle:
            step = f"follow:{cover['status']}"
        elif cover["status"] == "open" and alert["status"] != "closed":
            step = "wait"
        elif cover["status"] != "closed":
            step = "note:closed" if alert["status"] == "closed" else "note"
        else:
            continue
        pair = f"{ref}|{target}"
        seen[pair] = step
        if done.get(pair) == step:
            continue
        try:
            if idle:
                q.link_duplicate(ref, target, worker=WATCH_LINK_WORKER)
            else:
                text = f"{ref} covers the same CI run: {evidence['url']} attempt {evidence['attempt']}. "
                if step == "wait":
                    edge = f"{local_host()}/{ref}"
                    edges = list((q.get(target) or {}).get("blocked_by") or [])
                    if edge not in edges:
                        q.update(target, blocked_by=[*edges, edge])
                    text += "It already has a worker, so this ticket waits for its result."
                elif step == "note":
                    text += "Both have a worker; agree on one investigation before changing code."
                    q.comment(ref, f"{target} covers the same CI run and also has a worker; "
                              "agree on one investigation before changing code.", by="system")
                else:
                    summary = str(((q.get(ref) or {}).get("resolution") or {}).get("summary") or "no summary")
                    text += f"It is closed. Check its result before investigating again:\n{q._clip(summary, 2000)}"
                q.comment(target, text, by="system")
            q._log("WATCH_CI_PAIR", f"{ref} and {target}: {step}")
        except Exception as exc:  # noqa: BLE001 - one pair must not stop the checks
            q._log("WATCH_CI_PAIR", f"{ref} and {target}: {step} failed: {str(exc)[:200]}")
            if not isinstance(exc, ValueError):
                seen.pop(pair)  # An outage is retried; a refusal waits for a state change.
    if seen != done:
        with _lock():
            current = _load()
            current["ci_pairs"] = seen
            _save(current)


def _filed_ci_evidence(item):
    if item.get("source") != "wt-watch":
        return None
    header, marker, filed = item.get("note", "").partition("\nEvidence: ")
    if (not marker or header.endswith("\nReal data: False") or not filed.startswith("{")
            or "/actions/runs/" not in filed):
        return None
    try:
        return ast.literal_eval(_strip_failure_footer(filed))
    except (SyntaxError, ValueError):
        return None  # Legacy ticket notes can be clipped.


def _failed_ci_fingerprints(evidence):
    if not isinstance(evidence, dict):
        return set()
    fingerprints = evidence.get("failure_fingerprints")
    checks = evidence.get("checks" if "conclusion" in evidence else "test_jobs")
    if not isinstance(fingerprints, dict) or not isinstance(checks, dict):
        return set()
    return {(job, fingerprint) for job, values in fingerprints.items()
            if checks.get(job) == "failure" and isinstance(values, list)
            for fingerprint in values if isinstance(fingerprint, str) and fingerprint.strip()}


def _ci_recurrence(result, original):
    """Confirm only a diagnostic shared by two distinct real attempts."""
    if result["status"] != "fail" or result.get("real_data") is not True:
        return ""
    evidence = result["evidence"]
    run = _hosted_ci_run(evidence)
    fingerprints = _failed_ci_fingerprints(evidence)
    if not run or not fingerprints:
        return ""
    filed = _filed_ci_evidence(original)
    prior = _hosted_ci_run(filed)
    if not prior or prior[0] != run[0] or prior == run:
        return ""
    matches = fingerprints & _failed_ci_fingerprints(filed)
    if matches:
        job, fingerprint = min(matches)
        return (f"Matched CI failure in {job}: {fingerprint!r}. "
                f"{filed['url']} attempt {prior[2]} and {evidence['url']} attempt {run[2]}.")
    return ""


def legacy_ci_observation(item, link):
    """Previously generated hosted CI links asserted recurrence from a broad watch."""
    if link.get("worker") != WATCH_LINK_WORKER or link["kind"] != "earlier-attempt":
        return False
    evidence = link.get("evidence")
    if not isinstance(evidence, str) or not evidence.startswith(_WATCH_FAILURE_PREFIX):
        return False
    return bool(_ACTIONS_RUN.search(evidence) or ((item.get("dedupe_key") or "").startswith(_CI_INCIDENT_PREFIX))
                or any(_BYM_CI_COMMAND.search(line) for line in item.get("note", "").splitlines()
                       if line.startswith("Command: ")))


def _legacy_ci_keys(items):
    """Reuse generic and coverage-specific alerts, including closed investigations."""
    keys = {}
    for item in items:
        old_key = item.get("dedupe_key") or ""
        if (item.get("duplicate_of") or old_key.startswith(_CI_RUN_PREFIX)
                or not old_key.startswith(("watch:", _CI_INCIDENT_PREFIX))):
            continue
        if incident := _hosted_ci_key(_filed_ci_evidence(item)):
            keys.setdefault((item["project"], incident), old_key)
    return keys


_FLAP_PREFIX = "Watch failed again after passing while this ticket was still open.\nEvidence: "


def _cleared_alert(q, binding, by_ref, anchor, episode):
    """The generic alert a pass cleared, if the check should return to it.

    A pass does not prove the incident is over while someone still works its
    ticket (WT-176: a load dip mid-repair filed a second ticket and worker).
    Hosted CI incidents are keyed by run attempt and never reused here.
    """
    if "cleared_failure_ref" in binding:
        ref = binding["cleared_failure_ref"]
        alert = (by_ref.get(ref) or q.get(ref)) if ref else None
    else:  # A registry entry whose last pass predates the field.
        key = f"watch:{anchor}:{episode - 1}"
        alert = next((i for i in by_ref.values() if i.get("dedupe_key") == key), None)
    if (not alert or not re.fullmatch(r"watch:.+:\d+", alert.get("dedupe_key") or "")
            or _hosted_ci_key(_filed_ci_evidence(alert))):
        return None
    return alert


def _record_flap(q, failure, evidence):
    """Add a returning failure's evidence, once per materially distinct diagnostic."""
    text = _FLAP_PREFIX + q._clip(str(evidence), 4000)
    if any(event.get("event") == "comment"
           and _mask_volatile(event.get("text", "")) == _mask_volatile(text)
           for event in failure.get("history", [])):
        return failure
    return q.comment(failure["ref"], text, by="system") or failure


def _record_ci_contributors(q, failure, group):
    contributors = sorted({(bound["spec"]["name"], original["ref"]) for _, bound, original in group})
    text = "Hosted CI watch observations: " + ", ".join(f"{name} ({ref})" for name, ref in contributors)
    if any(event.get("event") == "comment" and event.get("text") == text
           for event in failure.get("history", [])):
        return failure
    return q.comment(failure["ref"], text, by="system") or failure


# Checks run in parallel subprocesses; queue and registry writes stay serial.
SCHEDULER_WORKERS = 4
# How stale a drain's view of ticket statuses may get (one read takes ~2 s).
INVENTORY_REFRESH_S = 60
# Every save rewrites the whole registry, so receipts are saved together. A
# receipt lost to a crash only means its check runs again: failure tickets
# are deduplicated by key (WT-196).
RECEIPT_FLUSH_S = 10


def run(name="", *, now=None, items=None, limit=1, workers=1):
    """Run due permanent checks with a bounded per-tick budget, not ticket timers.

    ``limit=None`` drains every due group. Running one check per daemon tick
    capped the scheduler near 75 runs/hour against ~450 demanded, so every
    watch ran ~every 95 min regardless of its interval (OPS-1087). The drain
    runs in chunks of ``2 * workers``, re-reading what is due between chunks
    and taking the most overdue relative to its interval first: one barrier
    batch of ~150 checks on a loaded host took ~10 min, during which no
    60-second check could run (OPS-1958). Only the check subprocesses run on
    ``workers`` threads; receipts and failure tickets are recorded in this thread.

    On a loaded host a drain may never empty, so it re-reads ticket statuses
    every ``INVENTORY_REFRESH_S``: a ticket closed mid-drain otherwise kept its
    checks waiting for the drain to end, 45 min in OPS-2310.
    """
    from . import queue as q, related
    refresh = items is None
    read_at = time.monotonic()
    items = inventory()[0] if refresh else items
    data = sync(items)
    if name and name not in data["checks"]:
        raise ValueError(f"watch {name!r} is not registered")
    by_ref = {i["ref"]: i for i in items}
    results = []
    # A separate nonblocking run lock prevents overlapping daemon/manual runs;
    # the registry lock is held only for short reads and receipt writes.
    import fcntl
    path = _path().with_suffix(".run.lock")
    with path.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return []
        # Read the clock per chunk: a 60 s check must come due again mid-drain.
        clock = (lambda: now) if now is not None else time.time
        chunk = limit if limit is not None else max(1, 2 * workers)
        legacy_ci_keys = None
        if not name:
            _pair_ci_tickets(q, items)
        while True:
            if refresh and time.monotonic() - read_at >= INVENTORY_REFRESH_S:
                read_at = time.monotonic()
                items = inventory()[0]
                sync(items)
                by_ref = {i["ref"]: i for i in items}
                legacy_ci_keys = None
                if not name:
                    _pair_ci_tickets(q, items)
            batch_at = clock()
            registry = _load()
            observations = registry.get("ci_observations", {})
            due = _due_groups(registry, by_ref, name, batch_at, chunk)
            del registry
            receipts = []
            flushed_at = time.monotonic()
            try:
                for (peers, group, spec), result in _execute_all(due, workers, batch_at):
                    incident = ""
                    if result["status"] == "fail" and result.get("real_data") is True:
                        incident = _hosted_ci_key(result["evidence"])
                    if incident and legacy_ci_keys is None:
                        legacy_ci_keys = _legacy_ci_keys(items)
                    incident_key = legacy_ci_keys.get((spec["queue"], incident), incident) if incident else ""
                    # An alert already filed for this run stays its investigation.
                    already_filed = incident and any(
                        i.get("dedupe_key") == incident_key and i.get("project") == spec["queue"]
                        and not i.get("duplicate_of") for i in items)
                    cover = (_next_ci_cover(items, result["evidence"])
                             if incident and not already_filed else None)
                    remembered = observations.get(incident) if incident and not already_filed else None
                    receipt = dict(result, at=batch_at)
                    _record(peers, group, spec, receipt, by_ref, receipts, q, related,
                            incident_key, cover, remembered)
                    # Open and closed issue lists refresh independently. Keep proof
                    # across gaps, other watch groups and changes to the last receipt.
                    if cover and not remembered and receipt.get("failure_ref") == cover["ref"]:
                        observation = dict(ref=cover["ref"], at=batch_at)
                        with _lock():
                            current = _load()
                            current.setdefault("ci_observations", {})[incident] = observation
                            _save(current)
                        observations[incident] = observation
                    if time.monotonic() - flushed_at >= RECEIPT_FLUSH_S:
                        _save_receipts(receipts, results)
                        flushed_at = time.monotonic()
            finally:
                # Before the next chunk reads what is due.
                _save_receipts(receipts, results)
            if limit is not None or name or len(due) < chunk:
                break
    return results


def _due_groups(data, by_ref, name, now, limit):
    """Due execution groups, most overdue relative to their interval first."""
    wanted = _execution_key(data["checks"][name]) if name else None
    commands = {}
    for key, bound in data["bindings"].items():
        spec = bound["spec"]
        original = by_ref.get(spec["origin"], bound.get("origin_item") or
                              dict(ref=spec["origin"], status="closed"))
        commands.setdefault(_execution_key(spec), []).append((key, bound, original))
    groups = {}
    selected = set()
    for command, rows in commands.items():
        passed = any(bound.get("first_real_pass") for _, bound, _ in rows)
        group = (_next_ci_key(rows[0][1]["spec"]) if passed else None) or command
        groups.setdefault(group, []).extend(rows)
        if command == wanted or any(bound["spec"]["name"] == name for _, bound, _ in rows):
            selected.add(group)
    if name:
        groups = {group: rows for group, rows in groups.items() if group in selected}
    due = []
    for peers in groups.values():
        group = [row for row in peers if row[2].get("status") == "closed"]
        if not group:
            continue
        spec = group[0][1]["spec"]
        if _is_shared(group):
            # The commit that passed first is the least likely to leave next.
            # A manual run executes the check it names.
            spec = min((b for _, b, _ in group), key=lambda b: (
                b["spec"]["name"] != name, b.get("first_real_pass") or "~"))["spec"]
        cadence = min(bound["spec"]["every"] for _, bound, _ in group)
        last = max((b.get("last", {}) for _, b, _ in peers), key=lambda row: row.get("at", 0))
        last_at = last.get("at", 0)
        every = min(cadence, TIMEOUT_RETRY_S) if last.get("retry_timeout") else cadence
        if not name and last_at and now - last_at < every:
            continue
        lateness = float("inf") if not last_at else (now - last_at) / every
        due.append((lateness, -last_at, (peers, group, spec)))
    due.sort(key=lambda row: row[:2], reverse=True)
    return [row[2] for row in due[:limit]]


def _is_shared(group):
    """Whether one execution answers for differently registered commands."""
    return len({_execution_key(bound["spec"]) for _, bound, _ in group}) > 1


def _runner_sample():
    try:
        load = round(os.getloadavg()[0], 2)
    except (AttributeError, OSError):
        load = None
    return dict(at=round(time.time(), 3), load_1m=load)


def _execute_all(due, workers, batch_at):
    """Yield (group, receipt) as checks finish; one slow check delays no other."""
    from .queue import _log

    def timed(spec):
        start_sample = _runner_sample()
        started = time.monotonic()
        result = dict(_execute(spec), took=round(time.monotonic() - started, 1))
        if _timed_out(result):
            end_sample = _runner_sample()
            _log("WATCH_TIMEOUT", json.dumps(dict(
                batch_at=batch_at, batch_due=len(due), workers=workers, logical_cpus=os.cpu_count(),
                check=spec["name"], took=result["took"], started=start_sample, ended=end_sample,
            )))
            if _overloaded(start_sample, end_sample):
                result["overloaded"] = True
        return result
    if workers <= 1 or len(due) <= 1:
        for row in due:
            yield row, timed(row[2])
        return
    from concurrent.futures import ThreadPoolExecutor, as_completed
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="watchtower-check") as pool:
        futures = {pool.submit(timed, row[2]): row for row in due}
        for future in as_completed(futures):
            yield futures[future], future.result()


def _save_receipts(receipts, results):
    """Apply and clear the collected receipts in one registry write."""
    if not receipts:
        return
    with _lock():
        current = _load()
        for peers, update in receipts:
            for key, bound, original in peers:
                # A concurrent explicit replacement invalidates this receipt.
                target = current["bindings"].get(key)
                if not target or target["spec"]["revision"] != bound["spec"]["revision"]:
                    continue
                target.update(update, first_real_pass=target.get("first_real_pass") or update["first_real_pass"])
                if original.get("status") == "closed":
                    results.append(dict(origin=original["ref"], check=bound["spec"]["name"], **update["last"]))
        _save(current)
    receipts.clear()


def _record(peers, group, spec, result, by_ref, receipts, q, related, incident_key, cover=None, remembered=None):
    _, representative, _ = max(peers, key=lambda row: (
        row[1].get("episode", 0), row[1].get("last", {}).get("at", 0)))
    episode = representative.get("episode", 0)
    failure_ref = representative.get("failure_ref", "")
    # An older registry can have the pending receipt without the latch.
    pending_after_failure = bool(failure_ref and (
        representative.get("pending_after_failure") or _real_pending(representative.get("last", {}))))
    first_real_pass = representative.get("first_real_pass", "")
    cleared_failure_ref = representative.get("cleared_failure_ref")
    failure = None
    repeated = False
    hosted_ci = bool(_hosted_ci_run(result["evidence"]) or _BYM_CI_COMMAND.search(spec["command"]))
    previous_run = max((b.get("last", {}) for _, b, _ in peers), key=lambda row: row.get("at", 0))
    timeout_since = _retry_timeout_since(result, previous_run)
    if timeout_since is not None:
        # Recorded; the next run decides (WT-181).
        result.update(retry_timeout=True, timeout_since=timeout_since)
    elif result["status"] in ("fail", "error"):
        if remembered and (not cover or cover["ref"] == remembered["ref"]):
            cover = {"ref": remembered["ref"]}
            repeated = True
        previous = by_ref.get(failure_ref)
        if not previous and failure_ref and not repeated:
            previous = q.get(failure_ref)
        evidence = result["evidence"]
        startup_failures = (_startup_failures(evidence)
                            if result.get("real_data") is True and _STARTUP_COMMAND.search(spec["command"])
                            else {})
        # The first binding anchors the key even while its origin is reopened.
        anchor = peers[0][0]
        dedupe_key = f"watch:{anchor}:{episode}"
        predecessor = ""
        cleared = None
        previous_key = (previous or {}).get("dedupe_key", "")
        # Older registration replacements advanced the episode but
        # could leave the previous revision's failure ref in place.
        if incident_key:
            dedupe_key = incident_key
            # Keep the execution group's next generic alert off any legacy
            # key it previously used or just adopted for a hosted incident.
            if any(key.startswith("watch:") and key.endswith(f":{episode}")
                   for key in (previous_key, incident_key)):
                episode += 1
        elif previous_key.startswith("watch:") and previous_key.endswith(f":{episode}"):
            # A closed alert covered only the evidence it filed; a check
            # that stays red must still surface materially new evidence.
            if _should_rearm(previous, evidence, pending_after_failure, startup_failures):
                dedupe_key = f"watch:{anchor}:{episode + 1}"
                predecessor = failure_ref
            else:
                dedupe_key = previous_key
        elif not failure_ref:
            cleared = _cleared_alert(q, representative, by_ref, anchor, episode)
            predecessor = cleared["ref"] if cleared else ""
        origins = ", ".join(dict.fromkeys(original["ref"] for _, _, original in group))
        names = ", ".join(dict.fromkeys(b["spec"]["name"] for _, b, _ in group))
        contributors = group
        if _is_shared(group):
            # Hundreds of names would push the evidence past the note's cap.
            origins = f"{spec['origin']} and {len({o['ref'] for _, _, o in group}) - 1} other closed tickets"
            names = f"{spec['name']}, shared by every hosted next CI check whose commit has passed"
            contributors = [row for row in group if row[1]["spec"]["name"] == spec["name"]]
        evidence_quality = ""
        if incident_key:
            evidence_quality = "Check all failed jobs in this run attempt, even if this report covers only some.\n"
        elif result.get("real_data") is not True and hosted_ci:
            evidence_quality = "Real data: False\n"
        footer = _CI_FAILURE_FOOTER if hosted_ci else _FAILURE_FOOTER
        if startup_failures:
            # Keep passing samples in the full registry receipt. They can
            # otherwise push failed launches past the ticket note's cap.
            evidence = json.dumps(dict(slow_or_unclaimed=list(startup_failures.values())), sort_keys=True)
        if cover:
            seen = _hosted_ci_run(representative.get("last", {}).get("evidence"))
            repeated = repeated or (failure_ref == cover["ref"] and seen == _hosted_ci_run(evidence))
            try:
                failure = cover if repeated else _record_ci_observation(q, cover, evidence, names)
            except Exception as exc:  # noqa: BLE001 - file here rather than lose the failure
                q._log("WATCH_CI_PAIR", f"{cover['ref']}: observation failed, filing: {str(exc)[:200]}")
                cover = None
        if not cover:
            if _document_probes(evidence):
                evidence_quality += f"Boot diagnostic: v3:{_boot_digest(evidence)}\n"
            failure = q.enqueue(project=spec["queue"], source="wt-watch",
                                dedupe_key=dedupe_key, dedupe_while_active=predecessor,
                                title=f"Watch {spec['name']} failed ({spec['origin']})",
                                note=f"Originals: {origins}\nCheck: {names}\n"
                                     f"Command: {spec['command']}\nWhere: {spec['where']}\n{evidence_quality}"
                                     f"Evidence: {evidence}{footer}")
        if incident_key and not cover:
            failure = _record_ci_contributors(q, failure, contributors)
        if cleared:
            if failure["ref"] == cleared["ref"]:
                # Resume that alert's episode, or the next red run would not
                # recognise its key and would file the duplicate after all.
                episode = int(failure["dedupe_key"].rsplit(":", 1)[1])
                failure = _record_flap(q, failure, evidence)
        elif failure["ref"] != failure_ref:
            if predecessor:
                episode += 1
            pending_after_failure = False
        failure_ref = result["failure_ref"] = failure["ref"]
    elif result["status"] == "pass":
        first_real_pass = first_real_pass or q._now_iso()
        if failure_ref:
            episode += 1
            cleared_failure_ref = failure_ref
        failure_ref = ""
        pending_after_failure = False
    elif failure_ref and _real_pending(result):
        pending_after_failure = True
    update = dict(episode=episode, failure_ref=failure_ref, first_real_pass=first_real_pass,
                  pending_after_failure=pending_after_failure, last=result)
    if cleared_failure_ref is not None:
        update["cleared_failure_ref"] = cleared_failure_ref
    receipts.append((peers, update))
    if failure and not repeated:
        observations = []
        for _, bound, original in group:
            if original["ref"] == failure["ref"]:
                continue  # An alert can itself be closed with the same watch.
            if hosted_ci:
                evidence = _ci_recurrence(result, original)
            else:
                evidence = f"{_WATCH_FAILURE_PREFIX}{bound['spec']['name']} failed: {result['evidence']}"
            if evidence:
                observations.append((original, evidence))
        if observations:
            related.confirm_recurrences(failure, observations, WATCH_LINK_WORKER)


_runner = None


def schedule():
    """Never put a potentially slow check on the daemon's dispatch path."""
    global _runner
    import threading
    if _runner is not None and _runner.is_alive():
        return

    def work():
        try:
            run(limit=None, workers=SCHEDULER_WORKERS)
        except Exception as exc:
            from .queue import _log
            _log("WATCH_ERROR", str(exc)[:200])

    _runner = threading.Thread(target=work, name="watchtower-check", daemon=True)
    _runner.start()
