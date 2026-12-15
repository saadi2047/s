# pre-prod-kafka: raise low replication factor topics to RF 3

**Environment:** pre-prod (OpenShift `api.preprod.epay.sbi`, namespace `pre-prod-kafka`, cluster `pre-prod-kafka-cluster`). pre-prod is the **source** for the pre-prod-dc MirrorMaker 2, and app traffic is live, so run Step 5 in an agreed window.

Works on any Strimzi / Streams Kafka cluster in KRaft mode. It finds every topic whose replication factor is **below the target** (RF=1, RF=2), builds the reassignment file automatically, and adds the missing replicas. It keeps the existing replicas and the current leader, and reads the broker IDs from the broker pods, so it works whether they are 0,1,2 or 3,4,5.

> Run **all commands on the bastion**, not inside a pod (`exit` first if you are in `oc rsh`).
> Log in to the **pre-prod OpenShift cluster** first: `oc login https://api.preprod.epay.sbi:6443` (not dcpreprod).
> Use a capital **`K`** in Step 0. A small `k` is a different variable.
> If any step does not match the expected output, **stop** and share a screenshot.
> Only **Step 5** changes anything. Inform the OCP admin before it.

---

## Step 0: Set the environment (edit only these 3 lines)

```bash
NS=pre-prod-kafka                 # Kafka namespace
K=pre-prod-kafka-cluster          # Kafka cluster name
RF=3                              # target replication factor
echo "NS=$NS K=$K RF=$RF"
```

**Expected:** `NS=pre-prod-kafka K=pre-prod-kafka-cluster RF=3`

Known values (confirm with `oc get kafka -A` if unsure):

| Environment | NS | K |
|---|---|---|
| pre-prod-dc | `pre-prod-dc-kafka` | `pre-prod-dc-kafka-cluster` |
| pre-prod | `pre-prod-kafka` | `pre-prod-kafka-cluster` |
| dev | `dev-kafka` | `dev-kafka-cluster` |
| others | check with `oc get kafka -A` | |

---

## Step 1: Find the broker pod and broker IDs (read-only)

```bash
B=$(oc get pod -n $NS -l strimzi.io/cluster=$K,strimzi.io/broker-role=true -o jsonpath='{.items[0].metadata.name}')
BROKERS=$(oc get pod -n $NS -l strimzi.io/cluster=$K,strimzi.io/broker-role=true -o jsonpath='{.items[*].metadata.name}' | tr ' ' '\n' | sed 's/.*-//' | sort -n | tr '\n' ' ')
echo "Pod: $B"; echo "Broker IDs: $BROKERS"
```

**Expected:**
```
Pod: pre-prod-kafka-cluster-broker-0
Broker IDs: 0 1 2
```
- `Pod:` empty → wrong `NS` / `K`, or not logged in to the right cluster.
- Broker IDs must show **at least as many brokers as `RF`** (3 brokers for RF 3).

---

## Step 2: Health check (read-only)

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions
oc exec -n $NS $B -c kafka -- bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --list
oc get kafka $K -n $NS -o jsonpath='{.status.kafkaVersion} {.status.conditions[0].type}={.status.conditions[0].status}{"\n"}'
```

**Expected:**
- First command: **no output** (empty)
- Second command: `No partition reassignments found.`
- Third command: `<version> Ready=True`

If anything is under-replicated or a reassignment is already running → **stop**.

---

## Step 3: Build the reassignment file (read-only, file is created on the bastion only)

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe | awk -v BROKERS="$BROKERS" -v RF=$RF '
BEGIN { nb=split(BROKERS, br, " "); if (nb < RF) { print "ERROR: only " nb " brokers, cannot reach RF " RF > "/dev/stderr"; exit 1 } }
/PartitionCount:/ { for(i=1;i<=NF;i++){ if($i=="Topic:") t=$(i+1); if($i=="ReplicationFactor:") r=$(i+1) } if (r+0 < RF) low[t]=1; next }
/Partition:/ {
  for(i=1;i<=NF;i++){ if($i=="Topic:")t=$(i+1); if($i=="Partition:")p=$(i+1); if($i=="Leader:")l=$(i+1); if($i=="Replicas:")rep=$(i+1) }
  if (!(t in low)) next
  if (l < 0) { print "SKIP (no leader): " t "-" p > "/dev/stderr"; skipped++; next }
  delete have; n=split(rep, cur, ","); list=""; c=0
  for (j=1;j<=n;j++){ list=list (c?",":"") cur[j]; have[cur[j]]=1; c++ }
  start=0; for (j=1;j<=nb;j++) if (br[j]==l) start=j
  for (k=1;k<=nb && c<RF;k++){ idx=((start+k-1)%nb)+1; b=br[idx]; if (!(b in have)) { list=list "," b; have[b]=1; c++ } }
  out=out sep "{\"topic\":\"" t "\",\"partition\":" p ",\"replicas\":[" list "]}"; sep=",\n"; np++; tl[t]=1
}
END { if (np==0) { print "0 partitions - nothing to do" > "/dev/stderr"; exit 0 }
  print "{\"version\":1,\"partitions\":[\n" out "\n]}"; nt=0; for (x in tl) nt++
  print np " partitions in " nt " topics" (skipped? ", " skipped " skipped":"") > "/dev/stderr" }' > rf-fix.json
cat rf-fix.json
```

**Expected (example, the real topics and count will differ on pre-prod):**
```
16 partitions in 4 topics
{"version":1,"partitions":[
{"topic":"merchant_report_topic","partition":0,"replicas":[2,0,1]},
{"topic":"merchant_report_topic","partition":1,"replicas":[0,1,2]},
...
]}
```

**Check:**
- `0 partitions - nothing to do` → all topics are already at RF 3. **Stop here, nothing to change.**
- The first number in each `replicas` list is the current leader. Every list has `RF` different broker IDs.
- No `ERROR` line. If there is a `SKIP (no leader)` line, that partition is offline → **stop** and check it first.
- Read the topic names. Any surprise (system topic, a topic you don't recognise) → **stop** and check.

---

## Step 4: Check none of these topics is managed by a KafkaTopic resource (read-only)

```bash
grep -o '"topic":"[^"]*"' rf-fix.json | sort -u | cut -d'"' -f4 > rf-topics.txt
oc get kafkatopic -n $NS -o jsonpath='{range .items[*]}{.spec.topicName}{" "}{.metadata.name}{"\n"}{end}' | grep -wFf rf-topics.txt
```

**Expected:** **no output**.

If a topic appears here, it is managed by the Topic Operator (GitLab/Helm). For that topic, change `replicas` in its KafkaTopic through GitLab instead, and remove it from `rf-fix.json`. Otherwise the Topic Operator and the manual change can conflict.

---

## Step 5: ⚠️ CHANGE: copy the file into the pod and start the reassignment

```bash
oc exec -i -n $NS $B -c kafka -- bash -c 'cat > /tmp/rf-fix.json' < rf-fix.json
oc exec -n $NS $B -c kafka -- wc -l /tmp/rf-fix.json
oc exec -n $NS $B -c kafka -- bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --reassignment-json-file /tmp/rf-fix.json --execute --throttle 50000000
```

**Expected:**
- `wc -l` shows (number of partitions + 2), for example `18 /tmp/rf-fix.json` for 16 partitions.
- The execute output ends with:
```
Save this to use as the --reassignment-json-file option during rollback
Warning: You must run --verify periodically, until the reassignment completes, to ensure the throttle is removed.
The inter-broker throttle limit was set to 50000000 B/s
Successfully started partition reassignments for ...
```
- **Save a screenshot** of the "Current partition replica assignment" block (the old layout, for rollback).
- Online operation, no downtime. Throttle 50000000 = 50 MB/s.

---

## Step 6: Verify (read-only), wait 1-2 minutes after Step 5, repeat until all completed

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --reassignment-json-file /tmp/rf-fix.json --verify
```

**Expected:**
```
Status of partition reassignment:
Reassignment of partition <topic>-0 is completed.
... (one line per partition, all "is completed")
Clearing broker-level throttles on brokers 0,1,2
Clearing topic-level throttles on topics ...
```
- Any line says **"is still in progress"** → wait 1-2 minutes, run it again.
- Run it at least once **after** everything is completed. That is what removes the throttle.
- Big topics take longer. Keep repeating until all are completed.

---

## Step 7: Final check (read-only)

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe | awk -v RF=$RF '/PartitionCount:/{for(i=1;i<=NF;i++) if($i=="ReplicationFactor:" && $(i+1)+0<RF) c++} END{print c+0}'
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions
while read t; do oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $t; done < rf-topics.txt
```

**Expected:**
- First command: **`0`** (no topic below the target RF)
- Second command: **no output**
- Topic describe: `ReplicationFactor: 3`, and on every partition `Replicas:` and `Isr:` both show 3 brokers, for example:
```
Topic: merchant_report_topic  PartitionCount: 4  ReplicationFactor: 3  ...
  Topic: merchant_report_topic  Partition: 0  Leader: 2  Replicas: 2,0,1  Isr: 2,0,1
```

---

## Step 8: Check MirrorMaker 2 / Connect if the environment has them (read-only)

```bash
oc get kafkamirrormaker2 -n $NS -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.conditions[0].type}={.status.conditions[0].status}{"\n"}{range .status.connectors[*]}{.name}{" "}{.connector.state}{" tasks="}{.tasks[*].state}{"\n"}{end}{end}'
oc get kafkaconnector -n $NS -o custom-columns=NAME:.metadata.name,STATE:.spec.state,TASK:.status.connectorStatus.tasks[0].state
```

On pre-prod, MM2 does not run here (it runs on pre-prod-dc), so "No resources found" for MM2 is normal. After Step 6, also log in to **dcpreprod** and confirm the pre-prod-dc MM2 is still `RUNNING`:
```bash
oc get kafkamirrormaker2 -n pre-prod-dc-kafka -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.conditions[0].type}={.status.conditions[0].status}{"\n"}{range .status.connectors[*]}{.name}{" "}{.connector.state}{" tasks="}{.tasks[*].state}{"\n"}{end}{end}'
```

**Expected:** MM2 `Ready=True`, connectors `RUNNING`. Connectors in the same state as before (paused stays paused). "No resources found" is fine if the environment has no MM2 / Connect.

---

## Rollback: only during Step 5/6, if something goes wrong

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --reassignment-json-file /tmp/rf-fix.json --cancel
oc exec -n $NS $B -c kafka -- bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --reassignment-json-file /tmp/rf-fix.json --verify
```

The first command stops the reassignment and returns the partitions to their old layout. The second clears the throttle.

---

## Notes

- `default.replication.factor: 3` in `values.yaml` applies only to **new** topics created without an explicit RF. Existing topics change only through `kafka-reassign-partitions.sh`.
- If an app creates topics with `replicas=1` in code, ask the app team to change it to 3. Otherwise new environments will get RF=1 again.
- With 3 brokers, RF 3 is the maximum and the correct value. With `min.insync.replicas=2`, one broker can be down (for example during a rolling restart) and reads and writes continue.
- Log each run in the change ticket or daily log: environment, date, topics, "online, no impact".

## Change log

| Date | Environment | Topics | Result |
|---|---|---|---|
| 15 Dec 2026 | pre-prod-dc | merchant_report_topic, merchant_email_notification_topic, recon_fail_ack_topic, merchant_sms_notification_topic (16 partitions) | RF 1 → 3 done, MM2 running, no impact |
| | pre-prod | | |






NS=pre-prod-kafka; K=pre-prod-kafka-cluster
B=$(oc get pod -n $NS -l strimzi.io/cluster=$K,strimzi.io/broker-role=true -o jsonpath='{.items[0].metadata.name}')

# 1. Verify. Sab "is completed" aana chahiye, aur end mein "Clearing ... throttles"
oc exec -n $NS $B -c kafka -- bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --reassignment-json-file /tmp/rf-fix.json --verify 2>/dev/null

# 2. Koi RF<3 topic bacha? (0 aana chahiye)
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe 2>/dev/null | awk '/PartitionCount:/{for(i=1;i<=NF;i++) if($i=="ReplicationFactor:" && $(i+1)+0<3) c++} END{print c+0}'

# 3. Kisi topic pe throttle bacha? (0 aana chahiye)
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe 2>/dev/null | grep -c 'replication.throttled'

# 4. Under-replicated (khaali aana chahiye)
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions 2>/dev/null