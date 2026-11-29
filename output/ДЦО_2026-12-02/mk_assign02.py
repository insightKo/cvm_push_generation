import base64, pathlib, sys
H = pathlib.Path(__file__).resolve().parent
mode = sys.argv[1]; n = int(sys.argv[2]) if len(sys.argv) > 2 else 0
src = (H / "assign02.py").read_text(encoding="utf-8")
b = base64.b64encode((H / "cand02f.tsv").read_bytes()).decode()
src = src.replace('CAND = ""', f'CAND = "{b}"', 1).replace('MODE, N, MAXN = "greedy", 0, 200', f'MODE, N, MAXN = "{mode}", {n}, 200', 1)
(H / "assign02_run.py").write_text(src, encoding="utf-8"); print("ok", mode, n)
