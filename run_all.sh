#!/usr/bin/env bash
# Run as ./run_all.sh data/rtbene or ./run_all.sh --synthetic (about 1.5 to 2 hours with the defaults below)
set -euo pipefail
cd "$(dirname "$0")"
SRC=${1:?give the RT-BENE folder or --synthetic}
FRAMES=${FRAMES:-8000}; REPS=${REPS:-3}; PAR=${PAR:-4}; SCALE=${SCALE:-1,2,4}; SIZES=${SIZES:-64,128,256}
MEM=${MEM:-4g}; BATCH=${BATCH:-1}; STREAM=${STREAM:-1}
RATES=${RATES:-100,400,1000}; SREPS=${SREPS:-2}; WARMUP_S=${WARMUP_S:-10}; MEASURE_S=${MEASURE_S:-30}
PY=${HB_SPARK_PY:-.venv-spark/bin/python}
if [ "$SRC" = "--synthetic" ]; then SARGS=(--synthetic "$FRAMES"); else SARGS=(--rtbene "$SRC" --max-frames "$FRAMES"); fi
mkdir -p results

echo "== 0/3 Recording the environment (results/environment.txt)"
{
  echo "date: $(date -u +%FT%TZ)"
  echo "codespaces: ${CODESPACES:-no}   docker: $([ -f /.dockerenv ] && echo yes || echo no)"
  echo "settings: FRAMES=$FRAMES REPS=$REPS PAR=$PAR SCALE=$SCALE SIZES=$SIZES MEM=$MEM SRC=$SRC RATES=$RATES SREPS=$SREPS WARMUP_S=$WARMUP_S MEASURE_S=$MEASURE_S"
  echo; uname -a
  echo; (lscpu 2>/dev/null || sysctl -n machdep.cpu.brand_string) | head -20
  echo; echo "nproc: $(nproc 2>/dev/null || sysctl -n hw.ncpu)"
  (free -h 2>/dev/null || true)
  (cat /sys/fs/cgroup/cpu.max 2>/dev/null | sed 's/^/cgroup cpu.max: /' || true)
  (cat /sys/fs/cgroup/memory.max 2>/dev/null | sed 's/^/cgroup memory.max: /' || true)
  echo; java -version 2>&1
  FREEZE='import sys, importlib.metadata as m; print(sys.version); print("\n".join(sorted(f"{d.name}=={d.version}" for d in m.distributions())))'
  echo; echo "== spark env"; $PY -c "$FREEZE"
  echo; echo "== flink env"; ${HB_FLINK_PY:-.venv-flink/bin/python} -c "$FREEZE"
} > results/environment.txt 2>&1

echo "== 1/3 Preparing data ($FRAMES frames)"
$PY prepare_data.py "${SARGS[@]}" --out data/main
for s in ${SIZES//,/ }; do $PY prepare_data.py "${SARGS[@]}" --size $s --out data/size$s; done

if [ "$BATCH" = "1" ]; then
  echo "== 2/3 Running batch experiments E1-E4 ($REPS repetitions, parallelism $PAR)"
  $PY run_bench.py --data-root data --results results --reps "$REPS" --parallelism "$PAR" --scale "$SCALE" --sizes "$SIZES" --memory "$MEM"
fi
if [ "$STREAM" = "1" ]; then
  echo "== 2/3 Running streaming experiment E5 through Kafka (rates $RATES frames/s, $SREPS repetitions)"
  $PY run_stream.py --data data/main --results results --reps "$SREPS" --parallelism "$PAR" --rates "$RATES" --memory "$MEM" \
      --warmup-s "$WARMUP_S" --measure-s "$MEASURE_S" --quiet-s 8 --drain-max-s 60
fi

echo "== 3/3 Analyzing"
$PY analyze.py --results results
zip -qr results.zip results
echo "Done. Results are in results/ and results.zip"