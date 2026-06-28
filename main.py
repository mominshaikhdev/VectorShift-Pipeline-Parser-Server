"""
VectorShift Pipeline Parser — Backend

PDF spec:
  POST /pipelines/parse
  Body:   { "pipeline": "<json_string>" }
  Returns: { "num_nodes", "num_edges", "is_dag", "spans", ... }

The "pipeline" field is a **JSON-encoded string** containing nodes + edges.
We parse it server-side, run analysis, and return the results.
"""

import json
from collections import defaultdict
from typing import Any, Dict, List, Optional, Set, Tuple

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel


# App


app = FastAPI(title="VectorShift Pipeline Parser")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Pydantic schemas

class PipelineRequest(BaseModel):
    """
    The PDF says the pipeline is actually a *string*, not a dict.
    Body: { "pipeline": "<json_string>" }
    """
    pipeline: str



# Helpers

def _build_adjacency(
    edges: List[Dict[str, Any]],
    node_ids: Set[str],
) -> Tuple[Dict[str, List[str]], Dict[str, List[str]]]:
    """Return (forward adjacency, reverse adjacency)."""
    forward: Dict[str, List[str]] = {nid: [] for nid in node_ids}
    reverse: Dict[str, List[str]] = {nid: [] for nid in node_ids}
    for edge in edges:
        src = edge.get("source")
        tgt = edge.get("target")
        if src in forward and tgt in node_ids:
            forward[src].append(tgt)
            reverse[tgt].append(src)
    return forward, reverse


def _is_dag(forward: Dict[str, List[str]]) -> bool:
    """Detect whether the graph is a directed acyclic graph (DFS)."""
    WHITE, GREY, BLACK = 0, 1, 2
    state: Dict[str, int] = {nid: WHITE for nid in forward}

    def dfs(node: str) -> bool:
        state[node] = GREY
        for neighbour in forward.get(node, []):
            if state[neighbour] == GREY:
                return False
            if state[neighbour] == WHITE and not dfs(neighbour):
                return False
        state[node] = BLACK
        return True

    for node in forward:
        if state[node] == WHITE:
            if not dfs(node):
                return False
    return True


def _find_connected_components(
    forward: Dict[str, List[str]],
    reverse: Dict[str, List[str]],
) -> List[List[str]]:
    """
    Undirected connected components (BFS) — used for spans.
    Two nodes are "connected" if there is any edge between them in
    either direction.
    """
    undirected: Dict[str, List[str]] = defaultdict(list)
    for src, targets in forward.items():
        for tgt in targets:
            undirected[src].append(tgt)
            undirected[tgt].append(src)

    visited: Set[str] = set()
    components: List[List[str]] = []

    for start in undirected:
        if start in visited:
            continue
        queue = [start]
        visited.add(start)
        component: List[str] = []
        while queue:
            node = queue.pop(0)
            component.append(node)
            for neighbour in undirected.get(node, []):
                if neighbour not in visited:
                    visited.add(neighbour)
                    queue.append(neighbour)
        components.append(sorted(component))

    return components


def _group_by_type(nodes: List[Dict[str, Any]]) -> Dict[str, List[str]]:
    """Group node IDs by their type."""
    groups: Dict[str, List[str]] = defaultdict(list)
    for node in nodes:
        ntype = node.get("type", "unknown")
        groups[ntype].append(node["id"])
    return dict(groups)


def _topological_sort(
    forward: Dict[str, List[str]],
) -> Optional[List[str]]:
    """Return a topological ordering, or None if the graph has a cycle."""
    in_degree: Dict[str, int] = {nid: 0 for nid in forward}
    for src, targets in forward.items():
        for tgt in targets:
            in_degree[tgt] = in_degree.get(tgt, 0) + 1

    queue = [nid for nid, deg in in_degree.items() if deg == 0]
    order: List[str] = []

    while queue:
        node = queue.pop(0)
        order.append(node)
        for neighbour in forward.get(node, []):
            in_degree[neighbour] -= 1
            if in_degree[neighbour] == 0:
                queue.append(neighbour)

    return order if len(order) == len(forward) else None


def _longest_path(forward: Dict[str, List[str]]) -> int:
    """Longest path in a DAG (computes pipeline depth)."""
    topo = _topological_sort(forward)
    if topo is None:
        return -1
    dist: Dict[str, int] = {nid: 0 for nid in forward}
    for node in topo:
        for neighbour in forward.get(node, []):
            dist[neighbour] = max(dist[neighbour], dist[node] + 1)
    return max(dist.values()) if dist else 0

# Routes

@app.get("/")
def read_root():
    return {"Ping": "Pong"}


@app.post("/pipelines/parse")
def parse_pipeline(req: PipelineRequest):
    # 1. Parse the pipeline string
    try:
        pipeline_data = json.loads(req.pipeline)
    except json.JSONDecodeError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid JSON in pipeline field: {exc}",
        )

    nodes: List[Dict[str, Any]] = pipeline_data.get("nodes", [])
    edges: List[Dict[str, Any]] = pipeline_data.get("edges", [])

    node_ids = {n["id"] for n in nodes}

    # 2. Basic counts
    num_nodes = len(nodes)
    num_edges = len(edges)

    # 3. Build graph structures
    forward, reverse = _build_adjacency(edges, node_ids)

    # 4. DAG check
    is_dag = _is_dag(forward)

    # 5. Spans: group connected nodes
    components = _find_connected_components(forward, reverse)
    spans = []
    for i, component in enumerate(components):
        # Each span includes the component's node ids, size, and type breakdown
        span_nodes = [nid for nid in component if nid in node_ids]
        type_breakdown = _group_by_type(
            [n for n in nodes if n["id"] in span_nodes]
        )
        spans.append({
            "id": f"span-{i}",
            "node_ids": span_nodes,
            "size": len(span_nodes),
            "node_types": type_breakdown,
        })

    # 6. Extra metadata
    
    source_nodes = set()
    sink_nodes = set()
    for node in nodes:
        nid = node["id"]
        # If node has no incoming edges, it's an input
        if not reverse.get(nid):
            source_nodes.add(nid)
        # If node has no outgoing edges, it's an output
        if not forward.get(nid):
            sink_nodes.add(nid)

    node_type_groups = _group_by_type(nodes)

    pipeline_depth = _longest_path(forward) if is_dag else -1

    # 7. Return
    return {
        "num_nodes": num_nodes,
        "num_edges": num_edges,
        "is_dag": is_dag,
        "spans": spans,
        "input_nodes": sorted(source_nodes),
        "output_nodes": sorted(sink_nodes),
        "node_type_groups": node_type_groups,
        "pipeline_depth": pipeline_depth,
    }
