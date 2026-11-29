import csv, json, pathlib
H = pathlib.Path(__file__).resolve().parent
P = {p["k"]: p for p in json.load(open(H / "promos02b.json", encoding="utf-8"))}
U = [(int(r["k"]), P[int(r["k"])]["num"], r["sku"], r["typ"], int(r["disc"]), r["ds"])
     for r in csv.DictReader(open(H / "units02b.tsv", encoding="utf-8"), delimiter="\t")]
assert len(U) == 35 and all(P[k]["gold"] == g for k, _, g, *_ in U)
src = (H / "dco02b_pull.py").read_text(encoding="utf-8")
assert src.count("UNITS = []") == 1
(H / "dco02b_pull_run.py").write_text(src.replace("UNITS = []", f"UNITS = {U!r}"), encoding="utf-8")
print("акций", len(U), U[0], U[-1])
