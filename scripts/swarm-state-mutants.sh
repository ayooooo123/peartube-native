#!/usr/bin/env bash
# Throwaway: the lookup tests on the head, then on each mutant of src/node/network.rs.
f=src/node/network.rs
cp $f /tmp/head.rs
bad=0
tests() { cargo test --locked -p peartube-native --lib -- --test-threads=1 node::network::tests 2>&1 | tee /tmp/out.log | grep -E '^error|FAILED|panicked|test result|^test .*(lookup|resume)' ; grep -q '^test result: ok' /tmp/out.log; }
echo "== head"; tests || bad=1
mutant() {
  cp /tmp/head.rs $f; perl -0pi -e "$2" $f; touch $f
  if cmp -s /tmp/head.rs $f; then echo "== $1: NOT APPLIED"; bad=1; return; fi
  echo "== mutant $1"
  if tests; then echo "SURVIVED $1"; bad=1
  elif grep -q '^test result: FAILED' /tmp/out.log; then echo "KILLED $1"
  else echo "DID NOT BUILD $1"; bad=1; fi
}
mutant "m4 is_looking_up always true" 's/&& lock\(&self\.rounds\)\.looking_up\(key\)/&& key.len() == 32/'
mutant "resume keeps the old search" 's/let seen = lock\(&self\.network\.rounds\)\.end_searches\(\);/let seen = false;/'
mutant "no time limit" 's/if begins \{\n/if begins && round == 0 {\n/'
mutant "a failed round does not end it" 's/lock\(&network\.rounds\)\.finish\(&key, round\);/false;/'
mutant "the end is not reported" 's/        if seen\n            && !self\.closing/        if seen\n            && self.closing/'
mutant "no suspended check" 's/!self\.suspended\.load\(Ordering::Acquire\) && lock\(&self\.rounds\)\.looking_up/lock(&self.rounds).looking_up/'
exit $bad
