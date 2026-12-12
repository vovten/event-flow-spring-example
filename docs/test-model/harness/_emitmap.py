import glob, os, re, sys
sys.path.insert(0, ".")
import owners

model = set()
for f in glob.glob("../scenarios/*.md"):
    for line in open(f, encoding="utf-8"):
        if line.startswith("|"):
            c = [x.strip() for x in line.strip().strip("|").split("|")]
            if c and re.fullmatch(r"[A-Z][A-Z0-9]*(-[A-Za-z0-9]+)+", c[0]):
                model.add(c[0])

emitted = {}
for sid, scripts in owners.emit_map().items():
    for part in sid.split("/"):
        emitted.setdefault(owners.canon(part), set()).update(scripts)

cov = set(emitted) & model
print("model:", len(model), "emitted-in-model:", len(cov))
print("\nuncovered:", sorted(model - set(emitted)))
print("\nemitted-not-in-model:", sorted(set(emitted) - model))
print("\nmulti-script IDs:")
for s, sc in sorted(emitted.items()):
    if len(sc) > 1:
        print(f"  {s}: {sorted(sc)}")
