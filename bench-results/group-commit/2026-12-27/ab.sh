#!/bin/bash
# Interleaved A/B of the commit scaling bench: base vs new, one run each per round.
# usage: BASE=<bench binary> NEW=<bench binary> ab.sh ROUNDS OUTFILE
# (ONDA_SCALING_* pass through; BENCH_TMPDIR sets TMPDIR, e.g. a RAM disk).
# The binaries are `cargo test --release --features unsafe-fastpath --test
# commit_scaling_bench --no-run` of each tree.
set -u
: "${BASE:?set BASE}" "${NEW:?set NEW}"
ROUNDS=$1; OUT=$2; : > "$OUT"; export TMPDIR=${BENCH_TMPDIR:-$TMPDIR}
for r in $(seq 1 "$ROUNDS"); do
  for v in base new; do
    bin=$BASE; [ "$v" = new ] && bin=$NEW
    ONDA_SCALING_RUNS=1 "$bin" --ignored --nocapture --test-threads 1 2>&1 \
      | grep -E '^(per-cf|unified) ' | awk -v v=$v '{print v, $1, $2, $3, $4}' >> "$OUT"
  done
done
# medians
sort -k1,1 -k2,2 -k3,3 -k4,4n "$OUT" | awk '
{ k=$1" "$2" "$3" "$4; vals[k]=vals[k]" "$5; if(!(k in seen)){seen[k]=1; order[++n]=k} }
END { for(i=1;i<=n;i++){ k=order[i]; m=split(vals[k],a," "); 
  for(x=1;x<=m;x++)for(y=x+1;y<=m;y++)if(a[y]<a[x]){t=a[x];a[x]=a[y];a[y]=t}
  printf "%-28s median %9d  n=%d  [%s ]\n", k, a[int((m+1)/2)], m, vals[k] } }'
