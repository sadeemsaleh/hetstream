#!/usr/bin/env python3
"""Prepare the input files from RT-BENE, an upload (images + CSV labels), or synthetic eyes.

images/part-NN.jsonl: frame_id, idx, win, img (base64 PNG); labels/part-NN.csv: frame_id, idx, win, label."""
import argparse, base64, csv, glob, io, json, os, random, re, sys, time

from PIL import Image, ImageDraw, ImageFilter

WINDOW = 60


def encode_png(img, size):
    if size:
        img = img.resize((size, size), Image.BILINEAR)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return base64.b64encode(buf.getvalue()).decode("ascii")


def rtbene_frames(root, subjects, eye):
    """Yield (frame_id, label, image_path) from RT-BENE, skipping label 0.5 (annotator disagreement)."""
    index, by_num = {}, {}
    for ext in ("png", "jpg", "jpeg"):
        for p in glob.glob(os.path.join(root, "**", f"*.{ext}"), recursive=True):
            index.setdefault(os.path.basename(p), []).append(p)
            sm, nums = re.findall(r"s\d{3}", p), re.findall(r"\d+", os.path.basename(p))
            side = "left" if "left" in p.lower() else "right" if "right" in p.lower() else ""
            if sm and nums:
                by_num.setdefault((sm[-1], side, int(nums[0])), p)
    if not index:
        sys.exit(f"No images found under {root}. Did you unpack the subject archives?")
    label_files = sorted(glob.glob(os.path.join(root, "**", "s[0-9][0-9][0-9]_blink_labels.csv"), recursive=True))
    if subjects:
        label_files = [f for f in label_files if os.path.basename(f)[:4] in subjects]
    if not label_files:
        sys.exit(f"No sNNN_blink_labels.csv files found under {root} for subjects {subjects}.")
    missing = 0
    for lf in label_files:
        subj = os.path.basename(lf)[:4]
        with open(lf, newline="") as fh:
            for row in csv.reader(fh):
                if len(row) < 2:
                    continue
                name, lab = row[0].strip(), row[1].strip()
                try:
                    lab = float(lab)
                except ValueError:
                    continue
                if lab == 0.5:
                    continue
                base = os.path.basename(name)
                cands = index.get(base) or index.get(base.replace("left", eye).replace("right", eye)) or []
                cands = [c for c in cands if f"{os.sep}{subj}" in c or subj in c] or cands
                cands = [c for c in cands if eye in os.path.basename(c) or eye in c] or cands
                if not cands:
                    nums = re.findall(r"\d+", base)
                    hit = nums and by_num.get((subj, eye, int(nums[0])))
                    cands = [hit] if hit else []
                if not cands:
                    missing += 1
                    continue
                yield f"{subj}_{os.path.splitext(base)[0]}", int(lab == 1.0), cands[0]
    if missing:
        print(f"warning: {missing} labelled frames had no matching image file and were skipped", file=sys.stderr)


def upload_frames(root):
    """Yield (frame_id, label, image_path) for an uploaded workload: images anywhere under ROOT (for example unpacked from a TAR archive) and one or more CSV files whose rows are `image file name, label`. Labels 1/1.0/closed mean closed, 0/0.0/open mean open; other values (such as RT-BENE's 0.5) are skipped."""
    index, by_num = {}, {}
    for ext in ("png", "jpg", "jpeg"):
        for p in glob.glob(os.path.join(root, "**", f"*.{ext}"), recursive=True):
            index.setdefault(os.path.basename(p), p)
            nums = re.findall(r"\d+", os.path.basename(p))
            if nums:
                by_num.setdefault(int(nums[-1]), p)
    if not index:
        sys.exit(f"No images found under {root}.")
    csvs = sorted(glob.glob(os.path.join(root, "**", "*.csv"), recursive=True))
    if not csvs:
        sys.exit(f"No CSV label file found under {root}.")
    missing = 0
    for lf in csvs:
        with open(lf, newline="") as fh:
            for row in csv.reader(fh):
                if len(row) < 2:
                    continue
                name, lab = row[0].strip(), row[1].strip().lower()
                if lab in ("1", "1.0", "closed"):
                    lab = 1
                elif lab in ("0", "0.0", "open"):
                    lab = 0
                else:
                    continue
                base = os.path.basename(name)
                path = index.get(base)
                if path is None:
                    nums = re.findall(r"\d+", base)
                    path = by_num.get(int(nums[-1])) if nums else None
                if path is None:
                    missing += 1
                    continue
                yield f"u_{os.path.splitext(base)[0]}", lab, path
    if missing:
        print(f"warning: {missing} labelled rows had no matching image and were skipped", file=sys.stderr)


def synthetic_frames(n, seed):
    """Eye-like images: an open eye (ellipse + iris) or a closed eye (lid line); blinks come in short bursts."""
    rnd = random.Random(seed)
    closed_left = 0
    for i in range(n):
        if closed_left == 0 and rnd.random() < 0.02:
            closed_left = rnd.randint(4, 9)
        closed = closed_left > 0
        closed_left = max(0, closed_left - 1)
        img = Image.new("L", (96, 96), color=rnd.randint(150, 190))
        d = ImageDraw.Draw(img)
        if closed:
            d.arc((14, 30, 82, 66), 0, 180, fill=rnd.randint(20, 50), width=4)
        else:
            d.ellipse((14, 30, 82, 66), fill=rnd.randint(215, 245), outline=40, width=2)
            d.ellipse((36, 36, 60, 60), fill=rnd.randint(30, 70))
        img = img.filter(ImageFilter.GaussianBlur(0.8))
        yield f"syn_{i:07d}", int(closed), img


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--rtbene", metavar="ROOT", help="RT-BENE root folder (unpacked)")
    src.add_argument("--synthetic", type=int, metavar="N", help="generate N synthetic frames")
    src.add_argument("--upload", metavar="ROOT", help="uploaded images + CSV labels (web interface)")
    ap.add_argument("--subjects", default="", help="RT-BENE subjects, e.g. s000,s001 (default: all)")
    ap.add_argument("--eye", default="left", choices=["left", "right"], help="RT-BENE eye images to use")
    ap.add_argument("--max-frames", type=int, default=0, help="keep at most this many frames (0 = all)")
    ap.add_argument("--size", type=int, default=0, help="resize images to SIZE x SIZE pixels (0 = keep)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--shards", type=int, default=8, help="number of part files per dataset (>= max parallelism)")
    ap.add_argument("--out", required=True, help="output folder")
    a = ap.parse_args()

    os.makedirs(a.out, exist_ok=True)
    t0 = time.time()
    n = n_closed = img_bytes = 0
    os.makedirs(os.path.join(a.out, "images"), exist_ok=True)
    os.makedirs(os.path.join(a.out, "labels"), exist_ok=True)
    fis = [open(os.path.join(a.out, "images", f"part-{k:02d}.jsonl"), "w") for k in range(a.shards)]
    fls = [open(os.path.join(a.out, "labels", f"part-{k:02d}.csv"), "w", newline="") for k in range(a.shards)]
    wls = [csv.writer(f) for f in fls]
    if a.rtbene:
        frames = rtbene_frames(a.rtbene, [s.strip() for s in a.subjects.split(",") if s.strip()], a.eye)
    elif a.upload:
        frames = upload_frames(a.upload)
    else:
        frames = synthetic_frames(a.synthetic, a.seed)
    for fid, lab, img in frames:
        if a.max_frames and n >= a.max_frames:
            break
        if isinstance(img, str):
            img = Image.open(img).convert("L")
        b64 = encode_png(img, a.size)
        k = n % a.shards
        fis[k].write(json.dumps({"frame_id": fid, "idx": n, "win": n // WINDOW, "img": b64}) + "\n")
        wls[k].writerow([fid, n, n // WINDOW, lab])
        n += 1
        n_closed += lab
        img_bytes += len(b64) * 3 // 4
    for f in fis + fls:
        f.close()
    meta = {"source": "rtbene" if a.rtbene else "upload" if a.upload else "synthetic", "frames": n, "closed_frames": n_closed,
            "window_frames": WINDOW, "image_size_px": a.size or "original",
            "avg_image_bytes": round(img_bytes / max(n, 1)), "subjects": a.subjects or "all",
            "eye": a.eye, "shards": a.shards, "seconds": round(time.time() - t0, 1)}
    json.dump(meta, open(os.path.join(a.out, "meta.json"), "w"), indent=2)
    print(json.dumps(meta, indent=2))
    if n == 0:
        sys.exit("No frames were written.")


if __name__ == "__main__":
    main()
