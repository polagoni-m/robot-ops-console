# Both diagnosis blocks. Finished pairs, rounds and the cost group are skipped; anything half done is set aside and run again in full.
S=$1; cd ~/ws/robot-ops-events; . .venv/bin/activate; export PATH=$PWD/tools/node/bin:$PATH ROC_DISK_GUARD=/mnt/c:25 PYTHONUNBUFFERED=1
[ "$(git rev-parse --short HEAD)" = fdcb464 ] && [ -z "$(git status --porcelain -- backend scripts deploy schemas)" ] || { echo "code is not fdcb464"; exit 1; }
D=.run/diag; mkdir -p $D; echo $$ > $D/pid; B="-f deploy/events/compose.yaml"
docker compose $B down -v >/dev/null 2>&1
O=$D/old; if [ ! -d $O ]; then mkdir -p $O; git archive 501db50 backend/roc | tar x -C $O; cp backend/roc/v1/*_pb2* $O/backend/roc/v1/ 2>/dev/null; fi
{ echo services:; for s in ingest dispatch alerts console topology; do printf '  %s:\n    volumes: ["%s:/app/roc:ro"]\n' $s "$PWD/$O/backend/roc"; done; } > $D/old.yaml
printf 'services:\n  ingest:\n    environment:\n      ROC_MAX_INFLIGHT: "50"\n' > $D/inflight.yaml
aside() { [ -e "$1" ] || return 0; k=1; while [ -e "$1.unusable$k" ]; do k=$((k+1)); done; mv "$1" "$1.unusable$k"; echo "${2:-stopped before it was complete}" > "$1.unusable$k/REASON"; }
fresh() { docker compose $1 down -v >/dev/null 2>&1; docker compose $1 up -d --no-build --wait >/dev/null 2>&1 || { echo "stack did not start"; exit 1; }; }
pair() { P=$D/pair$1; mkdir -p $P
 for w in old new; do F="$B"; [ $w = old ] && F="$B -f $PWD/$D/old.yaml"; fresh "$F"
  c=$(docker compose $F exec -T alerts sh -c 'test -e /app/roc/events/supervise.py && echo new || echo old'); [ "$c" = $w ] || { echo "wrong code: $c"; exit 1; }
  sleep 60; echo "PAIR $1 $w $(date +%T)"; date +%s > $P/$w.start
  python scripts/events/bench_load.py --only telemetry --telemetry-rates 1250 --repeats 3 --out $P/$w.json 2>&1 | cut -c1-230; [ -s $P/$w.json ] || { echo "run failed"; exit 1; }
  date +%s > $P/$w.end; done
 python /mnt$S/pair.py $P /mnt$S | tee $P/summary.txt; touch $P/DONE; }
for n in 1 2 3; do [ -e $D/pair$n/DONE ] || { aside $D/pair$n; pair $n; }
 if grep -q "^DISTURBED" $D/pair$n/summary.txt && [ ! -e $D/pair$n.first ]; then mv $D/pair$n $D/pair$n.first; echo "repeating pair $n once"; pair $n; fi; done
echo "BLOCK 1 END $(date +%T)"
r=0; for order in "A B C" "B C A" "C A B"; do r=$((r+1)); R=$D/round$r; [ -e $R/DONE ] && continue; aside $R; mkdir -p $R
 for v in $order; do F="$B"; w=0.2; [ $v = B ] && w=5; [ $v = C ] && F="$B -f $PWD/$D/inflight.yaml"
  fresh "$F"; echo "ROUND $r $v limit $(docker compose $F exec -T ingest printenv ROC_MAX_INFLIGHT || echo default) $(date +%T)"; sleep 15
  date +%s > $R/$v.start; python /mnt$S/overload.py $r$v $w $R/$v.json || { echo "run failed"; exit 1; }; date +%s > $R/$v.end; done; touch $R/DONE; done
C=$D/cost; if [ ! -e $C/DONE ]; then aside $C; mkdir -p $C; i=0; for l in 2000 50 50 2000; do i=$((i+1)); F="$B"; [ $l = 50 ] && F="$B -f $PWD/$D/inflight.yaml"
 fresh "$F"; echo "COST $i limit $l $(date +%T)"; sleep 15; python scripts/events/bench_load.py --only telemetry --telemetry-rates 1000 --repeats 1 --out $C/$i-$l.json 2>&1 | cut -c1-230; [ -s $C/$i-$l.json ] || exit 1; done; touch $C/DONE; fi
docker compose $B down -v >/dev/null 2>&1; rm -f $D/pid; echo "BLOCK 2 END $(date +%T)"
