
import pathlib, subprocess
W = pathlib.Path("/tmp/dco2511")
for n in ("eff_pull.log", "aud25.log", "eff_model.log", "chain.done"):
    f = W / n
    print("==", n, "есть" if f.exists() else "нет")
    if f.exists():
        print("\n".join(f.read_text(errors="replace").splitlines()[-8:]))
print(subprocess.run(["sh", "-c", "ps -eo etime,args | grep '[d]co2511/'"], capture_output=True, text=True).stdout)
print(subprocess.run(["sh", "-c", "ls -la /tmp/dco2511"], capture_output=True, text=True).stdout)
