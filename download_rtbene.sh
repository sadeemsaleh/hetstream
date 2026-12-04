#!/usr/bin/env bash
# Usage: ./download_rtbene.sh [ROOT] [SUBJECTS]   (RT-BENE from Zenodo record 3685316, CC BY-NC-SA 4.0)
set -euo pipefail
cd "$(dirname "$0")"
ROOT=${1:-data/rtbene}
SUBJECTS=${2:-"000 001 002 003 004 005 006 007 008 009 010 011 012 013 014 015 016"}
URL=https://zenodo.org/records/3685316/files
mkdir -p "$ROOT"
get() {
  if [ ! -s "$2" ]; then curl -fL --retry 5 --retry-delay 5 -o "$2.part" "$URL/$1?download=1"; mv "$2.part" "$2"; fi
}
get rt_bene_subjects.csv "$ROOT/rt_bene_subjects.csv"
for n in $SUBJECTS; do
  s=s$n
  echo "== $s"
  mkdir -p "$ROOT/$s"
  get "${s}_blink_labels.csv" "$ROOT/$s/${s}_blink_labels.csv"
  if [ ! -f "$ROOT/$s/.unpacked" ]; then
    get "${s}_noglasses_eyes.tar" "$ROOT/${s}.tar"
    tar -xf "$ROOT/${s}.tar" -C "$ROOT/$s" && rm "$ROOT/${s}.tar" && touch "$ROOT/$s/.unpacked"
  fi
done
echo "RT-BENE is in $ROOT ($(find "$ROOT" -name '*.png' | wc -l) images)"
