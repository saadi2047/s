#!/usr/bin/env python3
# mq-switch.py - show / pause / run NEFT and RTGS MQ connectors (dev, sit, uat)
import json, subprocess, sys, time

ENVS = ["dev", "sit", "uat"]
NEFT = ["neft-mq-source", "neft-mq-sink", "neft-mis-mq-source", "neft-mis-mq-sink"]
RTGS = ["rtgs-mq-source", "rtgs-mq-sink", "rtgs-mis-mq-source", "rtgs-mis-mq-sink"]

G, Y, R, C, B, D, X = "\033[92m", "\033[93m", "\033[91m", "\033[96m", "\033[1m", "\033[2m", "\033[0m"
COLOR = {"RUNNING": G, "PAUSED": Y, "FAILED": R, "STOPPED": R}


def oc(args):
    p = subprocess.run(["oc"] + args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    return p.returncode, p.stdout, p.stderr


def get_status(env):
    rc, out, err = oc(["get", "kafkaconnector", "-n", env + "-kafka",
                       "-l", "strimzi.io/cluster=" + env + "-kafka-connect-mq", "-o", "json"])
    if rc != 0:
        print(R + "  Cannot read " + env + "-kafka: " + err.strip() + X)
        return {}
    data = {}
    for item in json.loads(out)["items"]:
        name = item["metadata"]["name"]
        want = item["spec"].get("state", "running").upper()
        tasks = item.get("status", {}).get("connectorStatus", {}).get("tasks", [])
        task = tasks[0]["state"] if tasks else "-"
        pod = tasks[0]["worker_id"].split(".")[0].split("-")[-2:] if tasks else ["-"]
        data[name] = (want, task, "-".join(pod))
    return data


def show(title):
    print("\n" + B + C + "=" * 66 + "\n  " + title + "\n" + "=" * 66 + X)
    for env in ENVS:
        st = get_status(env)
        print("\n" + B + "  " + env.upper() + "-KAFKA" + X)
        print(D + "  {:<22}{:<7}{:<11}{:<11}{:<11}{}".format(
            "CONNECTOR", "FLOW", "DESIRED", "ACTUAL", "POD", "CHECK") + X)
        for name in NEFT + RTGS:
            if name not in st:
                print("  {:<22}{}".format(name, R + "NOT FOUND" + X))
                continue
            want, task, pod = st[name]
            flow = "NEFT" if name in NEFT else "RTGS"
            ok = G + "OK" + X if want == task else R + "MISMATCH" + X
            print("  {:<22}{:<7}{}{:<11}{}{}{:<11}{}{:<11}{}".format(
                name, flow, COLOR.get(want, ""), want, X,
                COLOR.get(task, D), task, X, pod, ok))


def ask(question, options):
    print("\n" + B + question + X)
    if "0" not in [k for k, _ in options]:
        options = options + [("0", "Cancel / Exit")]
    for key, label in options:
        print("  " + C + key + X + ") " + label)
    choice = input("  Select: ").strip()
    if choice not in [k for k, _ in options]:
        print(R + "  Wrong choice. Exit." + X)
        sys.exit(1)
    if choice == "0":
        print(Y + "  Cancelled. Nothing changed." + X)
        sys.exit(0)
    return choice


def set_state(env, state, names):
    for n in names:
        rc, out, err = oc(["patch", "kafkaconnector", n, "-n", env + "-kafka", "--type", "merge",
                           "-p", json.dumps({"spec": {"state": state}})])
        print("  " + (G + "done " if rc == 0 else R + "FAIL ") + X + env + " " + n + " -> " + state)


def wait_for(env, state, names, limit=120):
    print("\n" + D + "  Waiting for " + env + " connectors to show " + state.upper() + X, end="", flush=True)
    end = time.time() + limit
    while time.time() < end:
        st = get_status(env)
        if all(st.get(n, ("", ""))[1] == state.upper() for n in names):
            print(G + "  ready" + X)
            return
        print(".", end="", flush=True)
        time.sleep(5)
    print(Y + "  not ready after " + str(limit) + "s - check the table" + X)


def main():
    show("BEFORE - current status")
    action = ask("What do you want to do?", [("1", "Show status only"), ("2", "PAUSE"), ("3", "RUN"), ("0", "Exit")])
    if action in ("0", "1"):
        return
    env = ENVS[int(ask("Which environment?", [("1", "dev"), ("2", "sit"), ("3", "uat")])) - 1]
    flow = ask("Which flow?", [("1", "Only NEFT"), ("2", "Only RTGS"), ("3", "Both NEFT + RTGS")])
    names = {"1": NEFT, "2": RTGS, "3": NEFT + RTGS}[flow]
    label = {"1": "NEFT", "2": "RTGS", "3": "NEFT + RTGS"}[flow]
    state = "paused" if action == "2" else "running"

    print("\n" + Y + B + "  You are about to set " + label + " in " + env.upper() + " to " + state.upper() + X)
    if state == "running":
        others = [e for e in ENVS if e != env]
        print(Y + "  " + label + " will first be PAUSED in " + ", ".join(o.upper() for o in others)
              + " (shared IPH queues)" + X)
    if input("  Type YES to continue: ").strip() != "YES":
        print("  Cancelled.")
        return

    if state == "running":
        for o in others:
            set_state(o, "paused", names)
        for o in others:
            wait_for(o, "paused", names)
    set_state(env, state, names)
    wait_for(env, state, names)
    show("AFTER - new status")
    print("\n" + D + "  Note: oc patch is not GitLab. A Helm deploy resets state to values.yaml." + X + "\n")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n  Stopped.")
