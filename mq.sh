#!/bin/bash
# mq-switch.sh - show / pause / run NEFT and RTGS MQ connectors
ENVS="dev sit uat"
NEFT="neft-mq-source neft-mq-sink neft-mis-mq-source neft-mis-mq-sink"
RTGS="rtgs-mq-source rtgs-mq-sink rtgs-mis-mq-source rtgs-mis-mq-sink"

show() {
  for e in $ENVS; do
    echo "===== $e-kafka ====="
    oc get kafkaconnector -n $e-kafka -l strimzi.io/cluster=$e-kafka-connect-mq \
      -o custom-columns=NAME:.metadata.name,WANT:.spec.state,TASK:.status.connectorStatus.tasks[0].state
  done
}

setstate() {
  for c in $3; do
    oc patch kafkaconnector $c -n $1-kafka --type merge -p "{\"spec\":{\"state\":\"$2\"}}"
  done
}

show
echo
read -p "1=Show only  2=Pause  3=Run : " a
[ "$a" = "1" ] && exit 0
read -p "Environment (dev/sit/uat) : " e
case $e in dev|sit|uat) ;; *) echo "Wrong env"; exit 1;; esac
read -p "Flow (neft/rtgs/both) : " f
case $f in
  neft) L=$NEFT;; rtgs) L=$RTGS;; both) L="$NEFT $RTGS";;
  *) echo "Wrong flow"; exit 1;;
esac
[ "$a" = "2" ] && S=paused || S=running
read -p "Set $f in $e to $S. Type YES : " ok
[ "$ok" = "YES" ] || { echo "Cancelled"; exit 0; }

if [ "$S" = "running" ]; then
  for o in $ENVS; do
    [ "$o" != "$e" ] && setstate $o paused "$L"
  done
  echo "Other envs paused. Waiting 30s..."; sleep 30
fi
setstate $e $S "$L"
echo "Waiting 60s for connectors..."; sleep 60
show
