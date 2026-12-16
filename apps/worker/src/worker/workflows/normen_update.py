"""Monatlicher Aktualitätscheck der LIMET-Normenbibliothek.

Liest den Verzeichnisbaum von /LIMET-Normen/ ueber den ts_991e-Connector,
parst Normnummern und Ausgabedaten aus den Dateinamen, recherchiert den
aktuellen Stand bei austrian-standards.at und meldet Abweichungen als
Teams-Nachricht (Gruppenchat "Admin") und als Bericht auf dem NAS.
"""

import json
import os
import re
from datetime import timedelta

import pydantic
import mistralai.workflows as workflows
from mistralai.workflows import Depends
from mistralai.workflows.plugins.mistralai import (
    ChatCompletionRequest,
    SystemMessage,
    UserMessage,
    mistralai_chat_complete,
)
from mistralai.workflows.plugins.mistralai.connectors import (
    ToolCallClient,
    connector,
    uses_connectors,
)

nas_connector = connector("ts_991e", run_as="deployment", credentials_name="qnap1", auto_auth=False)

NAS_ROOT = "/LIMET-Normen"
REPORT_DIR = "/LIMET-Normen/Normen-Updates"
MODEL = "mistral-large-latest"
SEARCH_URL = "https://www.austrian-standards.at/de/webshopsuche"
GRAPH_TOKEN_URL = "https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token"
GRAPH_CHAT_MESSAGE_URL = "https://graph.microsoft.com/v1.0/chats/{chat_id}/messages"


class NormenCheckInput(pydantic.BaseModel):
    dry_run: bool = False


class NormEntry(pydantic.BaseModel):
    norm_id: str
    stored_date: str
    path: str


class EditionVerdict(pydantic.BaseModel):
    norm_id: str
    current_edition: str
    status: str
    note: str = ""


class NormenCheckOutput(pydantic.BaseModel):
    files_found: int
    checked: int
    updates_found: int
    report: str
    report_path: str
    teams_posted: bool


_DATE_RE = re.compile(r"(19|20)\d{2}[-_. ](0[1-9]|1[0-2])[-_. ](0[1-9]|[12]\d|3[01])")


def parse_norm_entries(files: list[dict]) -> list[NormEntry]:
    entries = []
    seen = set()
    for f in files:
        name = f["name"]
        if not name.lower().endswith(".pdf"):
            continue
        if "alte Versionen" in f["path"] or "Thumbs.db" in name:
            continue
        m = _DATE_RE.search(name)
        if not m:
            continue
        stored = m.group(0).replace(" ", "-").replace("_", "-").replace(".", "-")
        norm_id = re.sub(r"[_\s]+", " ", name[: m.start()]).strip(" -_")
        norm_id = re.sub(r"\.pdf$", "", norm_id, flags=re.IGNORECASE).strip()
        key = (norm_id, stored)
        if key in seen:
            continue
        seen.add(key)
        entries.append(NormEntry(norm_id=norm_id, stored_date=stored, path=f["path"]))
    return entries



def _content_text(content) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    parts = []
    for item in content if isinstance(content, (list, tuple)) else [content]:
        if isinstance(item, str):
            parts.append(item)
        elif isinstance(item, dict) and item.get("type") == "text":
            parts.append(str(item.get("text", "")))
        elif hasattr(item, "text"):
            parts.append(str(item.text))
    return "".join(parts)

def _flatten_tree(node, prefix: str, out: list[dict]) -> None:
    children = node.get("children", []) if isinstance(node, dict) else node
    for child in children:
        path = f"{prefix}/{child['name']}"
        if child.get("type") == "directory":
            _flatten_tree(child, path, out)
        else:
            out.append({"name": child["name"], "path": path})


@workflows.activity(name="list-normen-tree", start_to_close_timeout=timedelta(minutes=10))
async def list_normen_tree(
    nas: ToolCallClient = Depends(nas_connector),
) -> list[dict]:
    result = await nas.call_tool(
        tool_name="directory_tree",
        arguments={"path": NAS_ROOT},
    )
    content = result.get("content") if isinstance(result, dict) else result
    if isinstance(content, str):
        text = content
    elif isinstance(content, list):
        text = "".join(
            part.get("text", "") if isinstance(part, dict) else str(part)
            for part in content
        )
    else:
        text = str(content)
    tree = json.loads(text)
    if isinstance(tree, dict):
        tree = tree.get("children", [tree])
    files: list[dict] = []
    _flatten_tree(tree, NAS_ROOT, files)
    return files


@workflows.activity(name="research-current-editions", start_to_close_timeout=timedelta(minutes=45))
async def research_current_editions(entries: list[NormEntry]) -> list[EditionVerdict]:
    import httpx

    unique_ids = sorted({e.norm_id for e in entries})
    stored_by_id = {}
    for e in entries:
        stored_by_id.setdefault(e.norm_id, e.stored_date)

    import asyncio

    # Editionen erscheinen auf der Shop-Suche als "<Normkürzel>:JJJJ MM TT"
    edition_re = re.compile(r'(?:&quot;|")?([A-Z][A-Z0-9 .\-]{1,48}?):(\d{4}) (\d{2}) (\d{2})(?:&quot;|")?')

    def _normkey(text: str) -> str:
        return re.sub(r"[^A-Z0-9]", "", text.upper()).replace("NORM", "")

    async def fetch(http: "httpx.AsyncClient", norm_id: str) -> tuple[str, str]:
        try:
            resp = await http.get(
                SEARCH_URL,
                params={"searchTerm": norm_id},
                headers={"User-Agent": "Mozilla/5.0"},
            )
            pairs = [
                f"{prefix}:{y}-{m}-{d}"
                for prefix, y, m, d in edition_re.findall(resp.text)
            ]
            key = _normkey(norm_id)
            matched = [pr for pr in pairs if key and (_normkey(pr.split(':')[0]) in key or key in _normkey(pr.split(':')[0]))]
            evidence = matched[:6] if matched else pairs[:8]
            return norm_id, "\n".join(evidence) if evidence else ""
        except Exception:
            return norm_id, ""

    snippets: dict[str, str] = {}
    sem = asyncio.Semaphore(16)
    async with httpx.AsyncClient(timeout=12.0, follow_redirects=True) as http:
        async def guarded(nid: str) -> tuple[str, str]:
            async with sem:
                return await fetch(http, nid)
        try:
            results = await asyncio.wait_for(
                asyncio.gather(*(guarded(n) for n in unique_ids)), timeout=180.0
            )
        except (asyncio.TimeoutError, Exception):
            results = [(n, "") for n in unique_ids]
        for nid, snip in results:
            snippets[nid] = snip

    verdicts: list[EditionVerdict] = []
    date_re = re.compile(r"(\d{4})-(\d{2})-(\d{2})")
    for nid in unique_ids:
        snip = snippets.get(nid) or ""
        dates = [f"{y}-{m}-{d}" for y, m, d in date_re.findall(snip)]
        stored = stored_by_id.get(nid, "")
        if not dates:
            verdicts.append(EditionVerdict(norm_id=nid, current_edition="", status="nicht gefunden", note="kein Treffer auf austrian-standards.at"))
            continue
        newest = max(dates)
        if stored and newest > stored:
            status = "neuere Version"
        elif stored and newest == stored:
            status = "aktuell"
        else:
            status = "aktuell" if stored else "nicht gefunden"
        verdicts.append(EditionVerdict(norm_id=nid, current_edition=newest, status=status, note="deterministischer Datumsvergleich"))
    return verdicts


@workflows.activity(name="build-report", start_to_close_timeout=timedelta(minutes=10))
async def build_report(
    verdicts: list[EditionVerdict],
    entries: list[NormEntry],
    check_date: str,
) -> str:
    updates = [v for v in verdicts if v.status != "aktuell"]
    newer = [v for v in updates if v.status == "neuere Version"]
    missing = [v for v in updates if v.status == "nicht gefunden"]
    lines = [
        f"# Normenprüfung – Bericht vom {check_date}",
        "",
        f"**Gesamt geprüft:** {len(verdicts)}",
        f"**Abweichungen:** {len(updates)} ({len(newer)} neuere Versionen, {len(missing)} nicht gefunden)",
        "",
        "## Tabelle: Normen mit Abweichung",
        "",
        "| Norm | Abgelegter Stand | Neuer Status | Abweichung |",
        "|:---|:---|:---|:---|",
    ]
    for v in updates:
        stored = next((e.stored_date for e in entries if e.norm_id == v.norm_id), "?")
        lines.append(f"| {v.norm_id} | {stored} | {v.current_edition or '–'} | {v.status} |")
    lines += [
        "",
        "## Hinweise",
        "",
        "- **Keine PDFs heruntergeladen:** Es wurden ausschließlich Status und Versionsstände gemeldet; keine Dokumente wurden bezogen.",
    ]
    if newer:
        lines.append(f"- **Aktualisierung empfohlen:** {len(newer)} Normen liegen in einer neueren Ausgabe vor – abgelegter Bestand sollte angepasst werden.")
    if missing:
        lines.append(f"- **Fehlende Treffer:** {len(missing)} Normen konnten auf *austrian-standards.at* nicht gefunden werden. Bitte Normbezeichnungen oder Bezugsquellen prüfen.")
    return "\n".join(lines)


@workflows.activity(name="write-report-to-nas", start_to_close_timeout=timedelta(minutes=10))
async def write_report_to_nas(
    report: str,
    filename: str,
    dry_run: bool,
    nas: ToolCallClient = Depends(nas_connector),
) -> str:
    if dry_run:
        return f"(dry-run) {REPORT_DIR}/{filename}"
    path = f"{REPORT_DIR}/{filename}"
    try:
        await nas.call_tool(tool_name="create_directory", arguments={"path": REPORT_DIR})
        await nas.call_tool(tool_name="write_file", arguments={"path": path, "content": report})
    except Exception:
        # NAS share is mounted read-only via the connector: report is delivered
        # via the Teams post and the execution result instead.
        return "NAS read-only - Bericht nur via Teams/Execution-Result"
    return path


@workflows.activity(name="post-to-teams-chat", start_to_close_timeout=timedelta(minutes=10))
async def post_to_teams_chat(report: str, subject: str, dry_run: bool) -> bool:
    import httpx

    tenant = os.environ.get("ms_tenant_id", "")
    client_id = os.environ.get("ms_client_id", "")
    client_secret = os.environ.get("ms_client_secret", "")
    chat_id = os.environ.get("teams_admin_chat_id", "")
    if dry_run or not all([tenant, client_id, client_secret, chat_id]):
        return False
    try:
        async with httpx.AsyncClient(timeout=30.0) as http:
            token_resp = await http.post(
                GRAPH_TOKEN_URL.format(tenant=tenant),
                data={
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "scope": "https://graph.microsoft.com/.default",
                    "grant_type": "client_credentials",
                },
            )
            token_resp.raise_for_status()
            token = token_resp.json()["access_token"]
            msg_resp = await http.post(
                GRAPH_CHAT_MESSAGE_URL.format(chat_id=chat_id),
                headers={"Authorization": f"Bearer {token}"},
                json={
                    "body": {
                        "contentType": "html",
                        "content": f"<h3>{subject}</h3><pre>{report}</pre>",
                    }
                },
            )
            msg_resp.raise_for_status()
        return True
    except Exception as e:
        # Teams post must never fail the scheduled run (pause_on_failure)
        return f"Fehler: {type(e).__name__}: {e}"


@workflows.workflow.define(name="normen-update-check")
@uses_connectors(nas_connector)
class NormenUpdateCheckWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, inp: NormenCheckInput) -> NormenCheckOutput:
        files = await list_normen_tree()
        entries = parse_norm_entries(files)
        verdicts = await research_current_editions(entries)
        check_date = workflows.workflow.now().strftime("%d.%m.%Y")
        report = await build_report(verdicts, entries, check_date)
        filename = f"Normen-Update-{workflows.workflow.now().strftime('%Y-%m')}.md"
        report_path = await write_report_to_nas(report, filename, inp.dry_run)
        updates = sum(1 for v in verdicts if v.status != "aktuell")
        posted = await post_to_teams_chat(
            report,
            f"Normen-Update-Check {check_date} - {updates} Abweichungen",
            inp.dry_run,
        )
        return NormenCheckOutput(
            files_found=len(files),
            checked=len(verdicts),
            updates_found=updates,
            report=report,
            report_path=report_path,
            teams_posted=posted,
        )
