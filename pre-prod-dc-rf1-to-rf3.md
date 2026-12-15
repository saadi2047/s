# pre-prod-dc-kafka: RF 1 → 3 for RF=1 topics

**Environment:** pre-prod-dc (cluster `pre-prod-dc-kafka-cluster`, namespace `pre-prod-dc-kafka`)
**Brokers:** 0, 1, 2
**Topics (RF=1, 4 partitions each):** `merchant_report_topic`, `merchant_email_notification_topic`, `recon_fail_ack_topic`, `merchant_sms_notification_topic`
**Type:** Online operation, no downtime. One-time Kafka-level change (not through GitLab, these topics are not in Helm).

> Run **all commands on the bastion**, not inside a pod (`exit` first if you are in `oc rsh`).
> If any step does not match the expected output, **stop** and share a screenshot.
> Inform Namdev sir before Step 4.

---

## Step 0: Setup (read-only)

```bash
NS=pre-prod-dc-kafka; K=pre-prod-dc-kafka-cluster
B=$(oc get pod -n $NS -l strimzi.io/cluster=$K,strimzi.io/broker-role=true -o jsonpath='{.items[0].metadata.name}')
echo $B
```

**Expected:** `pre-prod-dc-kafka-cluster-broker-0` (or broker-1/2).
If empty → run `oc login` again.

---

## Step 1: Health check (read-only)

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe | grep -c 'ReplicationFactor: 1'
oc exec -n $NS $B -c kafka -- bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --list
```

**Expected:**
- First command: **no output** (empty)
- Second command: **`4`**
- Third command: `No partition reassignments found.`

---

## Step 2: Build the reassignment file (read-only, file is created on the bastion only)

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe | awk '
/PartitionCount:/ { for(i=1;i<=NF;i++) if($i=="Topic:") t=$(i+1); if ($0 ~ /ReplicationFactor: 1([^0-9]|$)/) rf1[t]=1; next }
/Partition:/ { for(i=1;i<=NF;i++){ if($i=="Topic:")t=$(i+1); if($i=="Partition:")p=$(i+1); if($i=="Leader:")l=$(i+1) }
  if ((t in rf1) && l>=0) { out=out sep "{\"topic\":\"" t "\",\"partition\":" p ",\"replicas\":[" l "," (l+1)%3 "," (l+2)%3 "]}"; sep=",\n"; n++ } }
END { print "{\"version\":1,\"partitions\":[\n" out "\n]}"; print n " partitions" > "/dev/stderr" }' > rf3.json
cat rf3.json
```

**Expected:**
```
16 partitions
{"version":1,"partitions":[
{"topic":"merchant_report_topic","partition":0,"replicas":[2,0,1]},
{"topic":"merchant_report_topic","partition":1,"replicas":[0,1,2]},
... (16 lines in total, only the 4 topics above)
{"topic":"merchant_sms_notification_topic","partition":3,"replicas":[0,1,2]}
]}
```

**Check:**
- It says **16 partitions**
- Only the 4 topics listed at the top
- Every line has 3 different broker IDs (0, 1, 2), with the current leader first

---

## Step 3: Copy the file into the broker pod

```bash
oc exec -i -n $NS $B -c kafka -- bash -c 'cat > /tmp/rf3.json' < rf3.json
oc exec -n $NS $B -c kafka -- wc -l /tmp/rf3.json
```

**Expected:** `18 /tmp/rf3.json`

---

## Step 4: ⚠️ CHANGE: start the reassignment

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --reassignment-json-file /tmp/rf3.json --execute --throttle 50000000
```

**Expected (end of output):**
```
Current partition replica assignment
{"version":1,"partitions":[ ... ]}
Save this to use as the --reassignment-json-file option during rollback
Warning: You must run --verify periodically, until the reassignment completes, to ensure the throttle is removed.
The inter-broker throttle limit was set to 50000000 B/s
Successfully started partition reassignments for merchant_report_topic-0,merchant_report_topic-1,...
```

- Must show **"Successfully started"**
- **Save a screenshot** of the "Current partition replica assignment" block. That is the old layout, used for rollback.
- Throttle 50000000 = 50 MB/s, so normal traffic is not affected.

---

## Step 5: Verify (read-only), wait 1-2 minutes after Step 4

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --reassignment-json-file /tmp/rf3.json --verify
```

**Expected:**
```
Status of partition reassignment:
Reassignment of partition merchant_report_topic-0 is completed.
... (16 lines, all "is completed")
Clearing broker-level throttles on brokers 0,1,2
Clearing topic-level throttles on topics merchant_report_topic,...
```

- If any line says **"is still in progress"**, wait 1-2 minutes and run the same command again.
- Keep running it until **all 16 say "is completed"**. This command also **removes the throttle**, so it must be run at least once after completion.

---

## Step 6: Final check (read-only)

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe | grep -c 'ReplicationFactor: 1'
oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions
for t in merchant_report_topic merchant_email_notification_topic recon_fail_ack_topic merchant_sms_notification_topic; do
  oc exec -n $NS $B -c kafka -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $t
done
```

**Expected:**
- First command: **`0`**
- Second command: **no output** (empty)
- Topic describe: `ReplicationFactor: 3`, and on every partition `Replicas:` and `Isr:` both show all 3 brokers, for example:
```
Topic: merchant_report_topic  PartitionCount: 4  ReplicationFactor: 3  Configs: ...min.insync.replicas=2...
  Topic: merchant_report_topic  Partition: 0  Leader: 2  Replicas: 2,0,1  Isr: 2,0,1
```

---

## Step 7: Check MirrorMaker 2 is still running (read-only)

```bash
oc get kafkamirrormaker2 -n $NS -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.conditions[0].type}={.status.conditions[0].status}{"\n"}{range .status.connectors[*]}{.name}{" "}{.connector.state}{" tasks="}{.tasks[*].state}{"\n"}{end}{end}'
```

**Expected:**
```
pre-prod-dc-kafka-mirror-maker Ready=True
source->target.MirrorCheckpointConnector RUNNING tasks=RUNNING ...
source->target.MirrorSourceConnector RUNNING tasks=RUNNING ...
```

---

## Rollback: only if something goes wrong during Step 4/5

```bash
oc exec -n $NS $B -c kafka -- bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --reassignment-json-file /tmp/rf3.json --cancel
```

This stops the in-progress reassignment and returns the partitions to their old layout. Then run Step 5 (`--verify`) once to clear the throttle.

---

## Notes

- `values.yaml` already has `default.replication.factor: 3`, but that only applies to **new** topics where the creator does not specify an RF. Existing topics only change with `kafka-reassign-partitions.sh`.
- Ask the app team who creates these 4 topics and whether `replicas=1` is set in code. If so, change it to 3, or the topics will come back as RF=1 in a new environment.
- For another environment, change `NS` and `K` in Step 0. Broker IDs must be 0, 1, 2. Check the Step 2 output before running Step 4.
