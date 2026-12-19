import json
import random
from contextlib import contextmanager

from integration import by_key, literal, named, require

VERTEX_COUNT = 33
GENERATED_CASES = 12
PROPERTY_SEED = 0


@contextmanager
def edge_graph(admin):
    admin.run("BEGIN")
    try:
        admin.run("CREATE TABLE public.rank_vertices (id bigint PRIMARY KEY, sort_key text NOT NULL)")
        admin.run(f"INSERT INTO public.rank_vertices SELECT n, n::text FROM generate_series(0, {VERTEX_COUNT - 1}) n")
        for label, key_type in (("e", "bigint"), ("f", "bigint"), ("g", "varchar(64)")):
            admin.run(f"CREATE TABLE public.rank_{label} (id {key_type} PRIMARY KEY, "
                      "source bigint NOT NULL REFERENCES public.rank_vertices, "
                      "target bigint NOT NULL REFERENCES public.rank_vertices)")
        vertices = [{"label": "v", "table": "public.rank_vertices", "key": "id", "sort_key": "sort_key"}]
        edges = [{"label": label, "table": f"public.rank_{label}", "key": "id", "source": "source", "source_label": "v",
                  "target": "target", "target_label": "v"} for label in ("g", "f", "e")]
        admin.run(f"SELECT hydradb.create_graph('edge_rank', {literal(json.dumps(vertices))}, {literal(json.dumps(edges))})")
        yield
    finally:
        admin.run("ROLLBACK")


def test_edge_caps_follow_label_and_key(admin):
    with edge_graph(admin):
        admin.run("INSERT INTO public.rank_e VALUES (1, 0, 2); INSERT INTO public.rank_f VALUES (1, 0, 1)")
        result = by_key(admin, "reachable_edges", {"v": 0}, graph="edge_rank", options={"max_depth": 1, "max_edges": 1})
        require(result["items"] == [named("e", 1, 1)], result)
    print("edge cap keeps e 1 rather than f 1 despite f's earlier endpoint")


def test_integer_edge_keys_rank_by_value(admin):
    with edge_graph(admin):
        admin.run("INSERT INTO public.rank_e VALUES (10,0,1), (2,0,2), (-2,0,3)")
        result = by_key(admin, "reachable_edges", {"v": 0}, graph="edge_rank", options={"max_depth": 1, "max_edges": 2})
        require(result["items"] == [named("e", -2, 1), named("e", 2, 1)], result)


def test_text_edge_keys_rank_bytewise(admin):
    with edge_graph(admin):
        admin.run("INSERT INTO public.rank_g VALUES ('2',0,1), ('10',0,2), ('é',0,3), ('é',0,4)")
        result = by_key(admin, "reachable_edges", {"v": 0}, graph="edge_rank", options={"max_depth": 1, "max_edges": 3})
        require(result["items"] == [named("g", key, 1) for key in ("10", "2", "e\u0301")], result)


def test_edge_ranking_respects_the_requested_direction(admin):
    with edge_graph(admin):
        admin.run("INSERT INTO public.rank_e VALUES (1,0,1), (2,2,0)")
        for direction, expected in (("outgoing", [1]), ("incoming", [2]), ("both", [1, 2])):
            result = by_key(admin, "reachable_edges", {"v": 0}, graph="edge_rank", options={"max_depth": 1, "direction": direction})
            require(result["items"] == [named("e", key, 1) for key in expected], result)


def test_edge_cap_reports_truncation_only_when_it_cuts(admin):
    with edge_graph(admin):
        admin.run("INSERT INTO public.rank_e VALUES (1,0,1), (2,0,2)")
        for cap in (0, 1, 2, 3):
            result = by_key(admin, "reachable_edges", {"v": 0}, graph="edge_rank", options={"max_depth": 1, "max_edges": cap})
            require(result["truncated"] == (["edges"] if cap < 2 else []), result)


def test_capped_edge_identity_is_independent_of_endpoint_order(admin):
    randomizer = random.Random(PROPERTY_SEED)
    integer_keys = [-(1 << 63), -10, -2, 0, 1, 2, 10, (1 << 63) - 1]
    text_keys = ["", "10", "2", "a", "e\u0301", "é", "\ue000", "😀"]
    with edge_graph(admin):
        for case in range(GENERATED_CASES):
            keys = {"e": integer_keys, "f": [1], "g": text_keys}
            if case:
                keys = {label: randomizer.sample(values, randomizer.randint(1, len(values))) for label, values in keys.items()}
            expected = [named(label, key, 1) for label in sorted(keys) for key in sorted(keys[label])]
            sort_keys = [randomizer.choice(text_keys) for _ in range(VERTEX_COUNT)]
            values = ",".join(f"({vertex},{literal(key)})" for vertex, key in enumerate(sort_keys))
            admin.run(f"UPDATE public.rank_vertices v SET sort_key = k.sort_key FROM (VALUES {values}) k(id,sort_key) WHERE v.id = k.id")
            for direction in ("outgoing", "incoming", "both"):
                for label, values in keys.items():
                    rows = []
                    for key in randomizer.sample(values, len(values)):
                        source, target = 0, randomizer.randrange(len(sort_keys))
                        if direction == "incoming" or (direction == "both" and randomizer.choice((False, True))):
                            source, target = target, source
                        rows.append(f"({literal(key) if isinstance(key, str) else key},{source},{target})")
                    admin.run(f"DELETE FROM public.rank_{label}; INSERT INTO public.rank_{label} VALUES {','.join(rows)}")
                for cap in (0, 1, randomizer.randrange(len(expected)), len(expected), len(expected) + 1):
                    result = by_key(admin, "reachable_edges", {"v": 0}, graph="edge_rank",
                                    options={"max_depth": 1, "max_edges": cap, "direction": direction})
                    require(result["items"] == expected[:cap], f"case {case}, {direction}, cap {cap}: {result}")
    print("generated edge caps match the label/key oracle for numeric boundaries, Unicode, endpoint permutations and directions")
