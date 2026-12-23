from __future__ import annotations

from pathlib import Path

import yaml


class Lineage:
    def __init__(self, data: dict):
        self.nodes, self.edges = data["nodes"], data["edges"]

    @classmethod
    def load(cls, path) -> "Lineage":
        return cls(yaml.safe_load(Path(path).read_text()))

    def find(self, text: str) -> str | None:
        t, best, best_len = text.lower(), None, 0
        for nid, n in self.nodes.items():
            for name in [nid, *n.get("aliases", [])]:
                if name.lower() in t and len(name) > best_len:
                    best, best_len = nid, len(name)
        return best

    def _walk(self, start: str, forward: bool) -> list:
        seen, queue, out = {start}, [start], []
        while queue:
            cur = queue.pop(0)
            for e in self.edges:
                a, b = (e["from"], e["to"]) if forward else (e["to"], e["from"])
                if a != cur:
                    continue
                out.append(e)
                if b not in seen:
                    seen.add(b)
                    queue.append(b)
        return out

    def edges_up(self, nid: str) -> list:
        return self._walk(nid, False)

    def edges_down(self, nid: str) -> list:
        return self._walk(nid, True)

    def upstream(self, nid: str) -> list:
        return sorted({e["from"] for e in self.edges_up(nid)})

    def downstream(self, nid: str) -> list:
        return sorted({e["to"] for e in self.edges_down(nid)})