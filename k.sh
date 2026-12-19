#!/bin/bash
# connect-scale.sh - scale pre-prod Kafka Connect and show resources
NS=pre-prod-kafka
KC=pre-prod-kafka-connect-mq
SEL=strimzi.io/cluster=$KC
NODESEL=workload-type=kafka

status() {
  echo; echo "== $KC  desired replicas: $(oc get kafkaconnect $KC -n $NS -o jsonpath='{.spec.replicas}') =="
  printf "%-30s %-8s %-10s %-8s %-8s %-8s %-8s %-9s %-9s\n" POD STATUS NODE CPU_REQ CPU_LIM MEM_REQ MEM_LIM CPU_USED MEM_USED
  PODS=$(oc get pods -n $NS -l $SEL -o jsonpath='{.items[*].metadata.name}')
  [ -z "$PODS" ] && echo "(no Connect pods running)"
  for p in $PODS; do
    IFS='|' read -r ph nd cr cl mr ml <<< "$(oc get pod $p -n $NS -o jsonpath='{.status.phase}|{.spec.nodeName}|{.spec.containers[0].resources.requests.cpu}|{.spec.containers[0].resources.limits.cpu}|{.spec.containers[0].resources.requests.memory}|{.spec.containers[0].resources.limits.memory}')"
    read -r cu mu <<< "$(oc adm top pod $p -n $NS --no-headers 2>/dev/null | awk '{print $2, $3}')"
    printf "%-30s %-8s %-10s %-8s %-8s %-8s %-8s %-9s %-9s\n" "$p" "$ph" "${nd%%.*}" "${cr:--}" "${cl:--}" "${mr:--}" "${ml:--}" "${cu:--}" "${mu:--}"
  done

  echo; echo "== Kafka nodes ($NODESEL) =="
  printf "%-12s %-10s %-10s %-16s %-16s %-12s\n" NODE ALLOC_CPU ALLOC_MEM CPU_REQUESTED MEM_REQUESTED USED_CPU/MEM
  for n in $(oc get nodes -l $NODESEL -o jsonpath='{.items[*].metadata.name}'); do
    read -r ac am <<< "$(oc get node $n -o jsonpath='{.status.allocatable.cpu} {.status.allocatable.memory}')"
    am=$(echo $am | awk '/Ki$/{sub(/Ki/,"");printf "%.1fGi",$1/1048576;next}{print}')
    rq=$(oc describe node $n | grep -A6 'Allocated resources' | awk '$1=="cpu"{c=$2" "$3} $1=="memory"{m=$2" "$3} END{print c"|"m}')
    used=$(oc adm top node $n --no-headers 2>/dev/null | awk '{print $3"/"$5}')
    printf "%-12s %-10s %-10s %-16s %-16s %-12s\n" "${n%%.*}" "$ac" "$am" "${rq%%|*}" "${rq##*|}" "${used:--}"
  done
}

scale() {
  local r=$1
  echo "This will set $KC replicas to $r (outside GitLab; a pre-prod pipeline run will reset it)."
  read -p "Type YES to continue: " a
  [ "$a" != "YES" ] && { echo "Cancelled. Nothing changed."; return; }
  oc patch kafkaconnect $KC -n $NS --type merge -p "{\"spec\":{\"replicas\":$r}}" || return
  echo "Waiting for pods..."
  for i in $(seq 1 60); do
    t=$(oc get pods -n $NS -l $SEL --no-headers 2>/dev/null | wc -l)
    c=$(oc get pods -n $NS -l $SEL --no-headers 2>/dev/null | grep -c ' 1/1 ')
    echo "  ready $c / total $t (want $r)"
    [ "$t" -eq "$r" ] && [ "$c" -eq "$r" ] && break
    sleep 10
  done
  status
}

while true; do
  echo; echo "1) Status   2) Scale to 0   3) Scale to 1   4) Scale to 3 (original)   0) Exit"
  read -p "Select: " o
  case $o in
    1) status ;; 2) scale 0 ;; 3) scale 1 ;; 4) scale 3 ;; 0) exit 0 ;;
    *) echo "Invalid option" ;;
  esac
done