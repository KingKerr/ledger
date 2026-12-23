from __future__ import annotations

import calendar
import math
import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

import pandas as pd

from ledger.lineage import Lineage
from ledger.secure import AccessDenied, SecureAccess

try:
    from ledger.generator import DEPTS
except ImportError:
    DEPTS = []

TOKEN = re.compile(r"[a-z0-9_]+")
STOP = {"the", "a", "an", "is", "are", "was", "were", "of", "to", "in", "on", "for", "and",
        "or", "what", "which", "how", "do", "does", "did", "i", "me", "my", "can", "be", "by",
        "with", "at", "it", "this", "that", "as", "from", "who", "where", "when", "why", "s"}
MONTHS = {m.lower(): i for i, m in enumerate(calendar.month_name) if m}
METRICS = {"headcount": "headcount", "attrition": "attrition_rate",
           "time to hire": "time_to_hire_days", "time-to-hire": "time_to_hire_days"}
LABEL = {"headcount": "Headcount", "attrition_rate": "Attrition rate",
         "time_to_hire_days": "Time to hire"}


@dataclass
class Chunk:
    id: str
    source: str
    heading: str
    text: str


@dataclass
class Answer:
    text: str
    citations: list = field(default_factory=list)
    refused: bool = False
    reason: str = ""
    intent: str = ""


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")


def _split(body: str, size: int = 1200) -> list:
    parts, cur = [], ""
    for p in body.split("\n\n"):
        if cur and len(cur) + len(p) > size:
            parts.append(cur)
            cur = p
        else:
            cur = f"{cur}\n\n{p}" if cur else p
    if cur:
        parts.append(cur)
    return parts


def _md_chunks(path: Path, rel: str) -> list:
    out, seen = [], Counter()
    heading, buf = path.stem, []

    def flush():
        body = "\n".join(buf).strip()
        for part in _split(body) if body else []:
            base = f"{rel}#{_slug(heading)}"
            seen[base] += 1
            cid = base if seen[base] == 1 else f"{base}-{seen[base]}"
            out.append(Chunk(cid, rel, heading, part))

    for line in path.read_text().splitlines():
        m = re.match(r"^#{1,4}\s+(.*)", line)
        if m:
            flush()
            heading, buf = m.group(1).strip(), []
        else:
            buf.append(line)
    flush()
    return out


class Index:
    def __init__(self, chunks: list):
        self.chunks = chunks
        self.docs = [self._tok(f"{c.heading} {c.text}") for c in chunks]
        self.df = Counter()
        for d in self.docs:
            self.df.update(set(d))
        self.avg = sum(len(d) for d in self.docs) / max(len(self.docs), 1)

    @staticmethod
    def _tok(text: str) -> list:
        return [w for w in TOKEN.findall(text.lower()) if w not in STOP and len(w) > 1]

    def search(self, query: str, k: int = 3) -> list:
        terms = list(dict.fromkeys(self._tok(query)))
        need = 1 if len(terms) < 2 else 2
        n, k1, b, out = len(self.chunks), 1.5, 0.75, []
        for chunk, doc in zip(self.chunks, self.docs):
            tf = Counter(doc)
            if sum(1 for t in terms if tf[t]) < need:
                continue
            score = 0.0
            for t in terms:
                if tf[t]:
                    idf = math.log(1 + (n - self.df[t] + 0.5) / (self.df[t] + 0.5))
                    score += idf * tf[t] * (k1 + 1) / (
                        tf[t] + k1 * (1 - b + b * len(doc) / self.avg))
            out.append((score, chunk))
        return sorted(out, key=lambda x: -x[0])[:k]


def build_index(root) -> Index:
    root, chunks = Path(root), []
    for f in [*sorted((root / "docs").rglob("*.md")), root / "README.md"]:
        if f.exists():
            chunks += _md_chunks(f, str(f.relative_to(root)))
    for f in [root / "metrics" / "metrics.yaml", *sorted((root / "contracts").glob("*.yaml"))]:
        if f.exists():
            rel = str(f.relative_to(root))
            chunks.append(Chunk(rel, rel, f.name, f.read_text()[:4000]))
    return Index(chunks)


def _metric(q: str) -> str | None:
    low = q.lower()
    return next((v for k, v in METRICS.items() if k in low), None)


def _month(q: str) -> str | None:
    m = re.search(r"\b(" + "|".join(MONTHS) + r")\s+(\d{4})\b", q.lower())
    if m:
        y, mo = int(m.group(2)), MONTHS[m.group(1)]
    else:
        m = re.search(r"\b(\d{4})-(\d{2})\b", q)
        if not m:
            return None
        y, mo = int(m.group(1)), int(m.group(2))
    if not 1 <= mo <= 12:
        return None
    return date(y, mo, calendar.monthrange(y, mo)[1]).isoformat()


def _dept(q: str) -> str | None:
    names = [d for d in list(DEPTS) if isinstance(d, str)]
    return next((d for d in names if re.search(rf"\b{re.escape(d)}\b", q, re.I)), None)


def _fmt(metric: str, v: float) -> str:
    if metric == "headcount":
        return f"{int(round(v))}"
    return f"{v:.2%}" if metric == "attrition_rate" else f"{v:.1f} days"


class Answerer:
    def __init__(self, sa: SecureAccess, index: Index, lineage: Lineage):
        self.sa, self.index, self.lineage = sa, index, lineage

    def _read(self, user: str, dataset: str, **kw) -> pd.DataFrame:
        return self.sa.read(user, dataset, purpose="qa", **kw)

    def ask(self, user: str, question: str) -> Answer:
        q = question.strip()
        if not q:
            return Answer("Ask a question about metrics, lineage, data quality or the docs.",
                          [], True, "empty", "none")
        try:
            for handler in (self._person, self._lineage, self._quality, self._definition,
                            self._value):
                ans = handler(user, q)
                if ans:
                    return ans
        except AccessDenied as e:
            return Answer(f"Your role cannot access that data: {e}", [], True,
                          "access_denied", "access")
        return self._retrieve(q)

    def _person(self, user: str, q: str) -> Answer | None:
        if not re.search(r"\b(salary|salaries|compensation|paid|pay)\b", q, re.I):
            return None
        m = re.search(r"EMP\d{5}", q.upper())
        if not m:
            return Answer("Name the employee ID (for example EMP00001) so access can be checked.",
                          [], True, "needs_employee_id", "person")
        df = self._read(user, "compensation", where={"emp_id": m.group()}, limit=1)
        cite = ["table:silver.comp_history"]
        if df.empty:
            return Answer(f"No compensation record for {m.group()} is visible to your role.",
                          cite, False, "", "person")
        row = df.iloc[0]
        pairs = ", ".join(f"{c}={row[c]:,.0f}" if isinstance(row[c], (int, float)) and c != "emp_id"
                          else f"{c}={row[c]}" for c in df.columns if c != "emp_id")
        return Answer(f"Compensation for {m.group()}: {pairs}.", cite, False, "", "person")

    def _lineage(self, user: str, q: str) -> Answer | None:
        if not re.search(r"(feeds?|come[s]? from|upstream|downstream|lineage|affect|impact|"
                         r"depend|derived|built from|where does)", q, re.I):
            return None
        node = self.lineage.find(q)
        if not node:
            return None
        down = bool(re.search(r"affect|impact|downstream|break|fail|bad", q, re.I))
        edges = self.lineage.edges_down(node) if down else self.lineage.edges_up(node)
        seen, lines = set(), []
        for e in edges:
            key = (e["from"], e["to"])
            if key not in seen:
                seen.add(key)
                lines.append(f"- {e['from']} -> {e['to']}: {e['how']}")
        if not lines:
            text = f"{node} has nothing {'downstream' if down else 'upstream'}."
        else:
            head = (f"If {node} fails, these assets are affected:" if down
                    else f"{node} is built from:")
            text = head + "\n" + "\n".join(lines)
        checks = self.lineage.nodes[node].get("checks")
        if checks:
            text += f"\nChecks guarding {node}: {', '.join(checks)}."
        return Answer(text, [f"lineage:{node}"], False, "", "lineage")

    def _quality(self, user: str, q: str) -> Answer | None:
        if not re.search(r"(health|fresh|failing|failed|quality|checks?\b|quarantin|rejected)",
                         q, re.I):
            return None
        try:
            df = self._read(user, "check_results", limit=200)
        except AccessDenied:
            raise
        except Exception:
            df = pd.DataFrame()
        cite = ["table:ops.check_results"]
        if df.empty:
            return Answer("No check results are recorded yet. Run `ledger check` to produce them.",
                          cite, False, "", "quality")
        when = df["checked_at"].max()
        bad = df[~df["passed"].astype(bool)]
        if bad.empty:
            return Answer(f"All {len(df)} checks passed as of {when}.", cite, False, "", "quality")
        items = "; ".join(f"{r['name']} ({r['severity']})" for _, r in bad.iterrows())
        return Answer(f"{len(bad)} of {len(df)} checks are failing as of {when}: {items}.",
                      cite, False, "", "quality")

    def _definition(self, user: str, q: str) -> Answer | None:
        metric = _metric(q)
        if not metric or not re.search(r"defin|calculat|comput|formula|\bmean|versions?|differ",
                                       q, re.I):
            return None
        df = self._read(user, "metric_definitions", where={"metric": metric}, limit=20)
        if df.empty:
            return None
        lines = [f"- v{int(r['version'])}{' (current)' if r['is_current'] else ''}: "
                 f"{r['description']}" for _, r in df.sort_values("version").iterrows()]
        cites = ["table:gold.metric_definitions"]
        hits = self.index.search(f"{metric} definition", 1)
        if hits:
            cites.append(f"doc:{hits[0][1].id}")
        return Answer(f"{LABEL[metric]} has these definition versions:\n" + "\n".join(lines),
                      cites, False, "", "definition")

    def _value(self, user: str, q: str) -> Answer | None:
        metric, month = _metric(q), _month(q)
        if not metric or not month:
            return None
        dept = _dept(q) or "ALL"
        cur = self._read(user, "metric_definitions",
                         where={"metric": metric, "is_current": True}, limit=5)
        if cur.empty:
            return None
        ver = int(cur.iloc[0]["version"])
        df = self._read(user, "metrics", where={"metric": metric, "metric_version": ver,
                                                "basis": "latest", "month_end": month,
                                                "dept": dept}, limit=5)
        cite = ["table:gold.metrics_monthly"]
        scope = "the company" if dept == "ALL" else dept
        when = datetime.strptime(month, "%Y-%m-%d").strftime("%B %Y")
        if df.empty:
            return Answer(f"No published {metric} value exists for {scope} in {when}.",
                          cite, False, "", "value")
        r = df.iloc[0]
        if bool(r.get("suppressed", False)) or pd.isna(r["value"]):
            return Answer(f"The {metric} value for {scope} in {when} is hidden because the group "
                          f"is too small to publish safely.", cite, False, "", "value")
        return Answer(f"{LABEL[metric]} for {scope} in {when} was {_fmt(metric, float(r['value']))} "
                      f"(definition v{ver}, latest data).", cite, False, "", "value")

    def _retrieve(self, q: str) -> Answer:
        hits = self.index.search(q, 3)
        if not hits:
            return Answer("I can't answer that from the project's docs, metric definitions, "
                          "lineage or quality records.", [], True, "no_source", "retrieval")
        top = hits[0][1]
        excerpt = top.text.strip()[:600]
        if len(top.text.strip()) > 600:
            excerpt = excerpt.rsplit(" ", 1)[0] + " ..."
        text = f"From {top.source} ({top.heading}):\n{excerpt}"
        more = [c.id for _, c in hits[1:]]
        if more:
            text += "\n\nAlso relevant: " + ", ".join(more)
        return Answer(text, [f"doc:{c.id}" for _, c in hits], False, "", "retrieval")