# NEFT / RTGS MQ Connectors – Manual Check Commands

Environments: **dev-kafka**, **sit-kafka**, **uat-kafka**
To use another environment, change `dev-kafka` to `sit-kafka` or `uat-kafka` in each command.

> **Rules to remember**
> - Only **one** environment may run a flow (NEFT or RTGS) at a time. They share the IPH queues.
> - Pause or run by patching `spec.state`. REST `curl .../pause` gets undone by the operator.
> - `oc patch` is not GitLab. A Helm deploy resets the state to what `values.yaml` says.
> - `tasks[0]` must have the **s**, otherwise you get `<none>`.
> - ✅ = read-only, safe anytime. ⚠️ = changes something.

---

## 1. Status

### 1.1 All connectors in one environment ✅
```
oc get kafkaconnector -n dev-kafka -o custom-columns=NAME:.metadata.name,WANT:.spec.state,TASK:.status.connectorStatus.tasks[0].state,POD:.status.connectorStatus.tasks[0].worker_id
```
- **WANT** = what we asked for (from the CR)
- **TASK** = what is actually happening
- WANT and TASK should match. `FAILED` needs a look.

### 1.2 Quick view, all 3 environments ✅
```
for e in dev sit uat; do echo "== $e =="; oc get kafkaconnector -n $e-kafka -o custom-columns=NAME:.metadata.name,WANT:.spec.state,TASK:.status.connectorStatus.tasks[0].state; done
```

### 1.3 One connector, full detail ✅
```
oc get kafkaconnector neft-mq-source -n dev-kafka -o yaml | grep -E "state:|worker_id"
```

---

## 2. Why a connector FAILED

### 2.1 Error message (trace) ✅
```
oc get kafkaconnector neft-mq-source -n dev-kafka -o yaml | grep -A5 trace
```

### 2.2 Connect pod logs ✅
```
oc logs dev-kafka-connect-mq-connect-0 -n dev-kafka --tail=200 | grep -Ei "error|exception|MQRC"
```
Check the pod shown in the POD column (connect-0, 1 or 2).

### 2.3 Logs from before a pod crash ✅
```
oc logs dev-kafka-connect-mq-connect-0 -n dev-kafka --previous --tail=200
```

### 2.4 Common MQ errors

| Error in trace | Meaning | Action |
|---|---|---|
| `MQRC_NOT_AUTHORIZED (2035)` | MQ user or channel auth | Check credentials, raise with IPH |
| `MQRC_HOST_NOT_AVAILABLE (2538)` | Cannot reach MQ host or port | Network or MQ listener down, raise with IPH |
| `MQRC_CHANNEL_NOT_AVAILABLE (2537)` | MQ channel stopped | Restart task once, then raise with IPH |
| `MQRC_UNKNOWN_OBJECT_NAME (2085)` | Queue name wrong or missing | Check queue name in values.yaml |
| `MQRC_Q_FULL (2053)` | Target queue full (sink) | Pause sink, inform IPH |

---

## 3. Pause / Run ⚠️

**Always pause the other environments first, then run the one you want.**

### 3.1 Pause NEFT ⚠️
```
for c in neft-mq-source neft-mq-sink neft-mis-mq-source neft-mis-mq-sink; do oc patch kafkaconnector $c -n dev-kafka --type merge -p '{"spec":{"state":"paused"}}'; done
```

### 3.2 Pause RTGS ⚠️
```
for c in rtgs-mq-source rtgs-mq-sink rtgs-mis-mq-source rtgs-mis-mq-sink; do oc patch kafkaconnector $c -n dev-kafka --type merge -p '{"spec":{"state":"paused"}}'; done
```

### 3.3 Run NEFT ⚠️
```
for c in neft-mq-source neft-mq-sink neft-mis-mq-source neft-mis-mq-sink; do oc patch kafkaconnector $c -n dev-kafka --type merge -p '{"spec":{"state":"running"}}'; done
```

### 3.4 Run RTGS ⚠️
```
for c in rtgs-mq-source rtgs-mq-sink rtgs-mis-mq-source rtgs-mis-mq-sink; do oc patch kafkaconnector $c -n dev-kafka --type merge -p '{"spec":{"state":"running"}}'; done
```

### 3.5 Both NEFT + RTGS
Run 3.1 + 3.2 to pause both, or 3.3 + 3.4 to run both.

### 3.6 One connector only ⚠️
```
oc patch kafkaconnector neft-mq-source -n dev-kafka --type merge -p '{"spec":{"state":"paused"}}'
```
Use `"running"` instead of `"paused"` to start it.

**After any change:** wait about 1 minute, then run 1.2.

---

## 4. Restart (does not change paused/running) ⚠️

### 4.1 Restart one connector ⚠️
```
oc annotate kafkaconnector neft-mq-source -n dev-kafka strimzi.io/restart="true" --overwrite
```

### 4.2 Restart only its task ⚠️
```
oc annotate kafkaconnector neft-mq-source -n dev-kafka strimzi.io/restart-task="0" --overwrite
```

### 4.3 Restart one Connect pod ⚠️
```
oc delete pod dev-kafka-connect-mq-connect-0 -n dev-kafka
```
The pod comes back by itself in about 1 minute. Its connectors return to it, or move to another pod.

---

## 5. Pod health ✅

```
oc get pods -n dev-kafka -o wide | grep connect-mq
```
Expect 3 pods, `1/1 Running`, on 3 different worker nodes, with low restarts.

---

## 6. HA settings check ✅

### 6.1 Auto-restart on a connector
```
oc get kafkaconnector neft-mq-source -n dev-kafka -o yaml | grep -A2 autoRestart
```
Expect `enabled: true`, `maxRestarts: 10`.

### 6.2 Faster takeover
```
oc get kafkaconnect dev-kafka-connect-mq -n dev-kafka -o yaml | grep scheduled
```
Expect `scheduled.rebalance.max.delay.ms: 60000`.

### 6.3 MQ reconnect
```
oc get kafkaconnector neft-mq-source -n dev-kafka -o yaml | grep reconnect
```
Expect `mq.client.reconnect.options: QMGR`.

> As of 9 Dec 2026, these HA settings are applied on **dev** only.

---

## 7. Connector → queue → topic

| Connector | MQ Queue | Kafka Topic |
|---|---|---|
| neft-mq-source | NeftInboundQueue | neft.inbound.kafka.topic |
| neft-mq-sink | NeftOutBoundQueue | neft.outbound.kafka.topic |
| neft-mis-mq-source | NeftMISCInboundQueue | neft.mis.inbound.kafka.topic |
| neft-mis-mq-sink | NeftMISCOutBoundQueue | neft.mis.outbound.kafka.topic |
| rtgs-mq-source | RTGSInboundQueue | rtgs.inbound.kafka.topic |
| rtgs-mq-sink | RTGSOutBoundQueue | rtgs.outbound.kafka.topic |
| rtgs-mis-mq-source | RTGSInbondMISQueue | rtgs.mis.inbound.kafka.topic |
| rtgs-mis-mq-sink | RTGSOutBondMISQueue | rtgs.mis.outbound.kafka.topic |

Queue managers: NEFT = `SBI_NEFT` (port 2001), RTGS = `SBI_RTGS` (port 2005)
