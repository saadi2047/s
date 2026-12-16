#!/usr/bin/env python3
# mq-switch.py - NEFT / RTGS MQ connector switch (dev, sit, uat). Python 3.6+
import getpass, json, os, re, subprocess, sys, time

ENVS = ["dev", "sit", "uat"]
NEFT = ["neft-mq-source", "neft-mq-sink", "neft-mis-mq-source", "neft-mis-mq-sink"]
RTGS = ["rtgs-mq-source", "rtgs-mq-sink", "rtgs-mis-mq-source", "rtgs-mis-mq-sink"]
FLOWS = {"neft": NEFT, "rtgs": RTGS, "both": NEFT + RTGS}
LOG = os.path.expanduser("~/mq-switch-audit.log")

G, Y, R, C, B, D, X = "\033[92m", "\033[93m", "\033[91m", "\033[96m", "\033[1m", "\033[2m", "\033[0m"
COLOR = {"RUNNING": G, "PAUSED": Y, "FAILED": R, "STOPPED": R, "UNASSIGNED": R}


# ---------- helpers ----------
def oc(args):
    p = subprocess.run(["oc"] + args, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                       universal_newlines=True)
    return p.returncode, p.stdout, p.stderr


def audit(action, env, flow, result):
    line = "{} | {} | {} | {} | {} | {}\n".format(
        time.strftime("%Y-%m-%d %H:%M:%S"), getpass.getuser(), action, env, flow, result)
    try:
        with open(LOG, "a") as f:
            f.write(line)
    except IOError:
        print(R + "  Could not write audit log " + LOG + X)


def reason(trace):
    if not trace:
        return ""
    for pat in (r"MQRC_[A-Z_]+", r"reason '?\d{4}'?", r"MQ[A-Z]{3}\d{4}[A-Z]?"):
        m = re.search(pat, trace)
        if m:
            return m.group(0)
    return trace.strip().splitlines()[0][:90]


def flow_of(name):
    return "NEFT" if name in NEFT else "RTGS"


# ---------- read status ----------
def get_status(env):
    rc, out, err = oc(["get", "kafkaconnector", "-n", env + "-kafka",
                       "-l", "strimzi.io/cluster=" + env + "-kafka-connect-mq", "-o", "json"])
    if rc != 0:
        print(R + "  Cannot read " + env + "-kafka: " + err.strip() + X)
        return None
    data = {}
    for item in json.loads(out)["items"]:
        cs = item.get("status", {}).get("connectorStatus", {})
        tasks = cs.get("tasks", [])
        t = tasks[0] if tasks else {}
        data[item["metadata"]["name"]] = {
            "want": item["spec"].get("state", "running").upper(),
            "task": t.get("state", "-"),
            "pod": "-".join(t.get("worker_id", "-").split(".")[0].split("-")[-2:]),
            "trace": t.get("trace", "") or cs.get("connector", {}).get("trace", ""),
        }
    return data


def all_status():
    return {e: get_status(e) for e in ENVS}


def conflicts(status):
    found = []
    for flow, names in (("NEFT", NEFT), ("RTGS", RTGS)):
        active = []
        for env, st in status.items():
            if not st:
                continue
            if any(n in st and (st[n]["want"] == "RUNNING" or st[n]["task"] == "RUNNING") for n in names):
                active.append(env.upper())
        if len(active) > 1:
            found.append((flow, active))
    return found


# ---------- display ----------
def show(title, status=None):
    status = status or all_status()
    print("\n" + B + C + "=" * 70 + "\n  " + title + "   " + D + time.strftime("%H:%M:%S") + X)
    print(B + C + "=" * 70 + X)
    for flow, envs in conflicts(status):
        print(R + B + "\n  !!! CONFLICT: " + flow + " is RUNNING in " + " and ".join(envs)
              + " - shared IPH queues. Pause one now !!!" + X)
    for env in ENVS:
        st = status[env]
        print("\n" + B + "  " + env.upper() + "-KAFKA" + X)
        if st is None:
            continue
        print(D + "  {:<22}{:<7}{:<11}{:<11}{:<11}{}".format(
            "CONNECTOR", "FLOW", "DESIRED", "ACTUAL", "POD", "CHECK") + X)
        failed = []
        for name in NEFT + RTGS:
            if name not in st:
                print("  {:<22}{}".format(name, R + "NOT FOUND" + X))
                continue
            s = st[name]
            ok = G + "OK" + X if s["want"] == s["task"] else R + "MISMATCH" + X
            print("  {:<22}{:<7}{}{:<11}{}{}{:<11}{}{:<11}{}".format(
                name, flow_of(name), COLOR.get(s["want"], ""), s["want"], X,
                COLOR.get(s["task"], D), s["task"], X, s["pod"], ok))
            if s["task"] == "FAILED":
                failed.append((name, reason(s["trace"])))
        for name, why in failed:
            print(R + "    > " + name + " FAILED: " + (why or "no error text - check pod logs") + X)
    return status


# ---------- changes ----------
def patch_cmd(env, name, state):
    return ["patch", "kafkaconnector", name, "-n", env + "-kafka", "--type", "merge",
            "-p", json.dumps({"spec": {"state": state}})]


def restart_cmd(env, name):
    return ["annotate", "kafkaconnector", name, "-n", env + "-kafka",
            "strimzi.io/restart=true", "--overwrite"]


def run_cmds(cmds):
    ok = True
    for label, args in cmds:
        rc, out, err = oc(args)
        ok = ok and rc == 0
        print("  " + (G + "done " if rc == 0 else R + "FAIL ") + X + label
              + ("" if rc == 0 else "  " + R + err.strip() + X))
    return ok


def wait_for(env, state, names, limit=120):
    print(D + "  Waiting for " + env + " to show " + state.upper() + X, end="", flush=True)
    end = time.time() + limit
    while time.time() < end:
        st = get_status(env) or {}
        if all(st.get(n, {}).get("task") == state.upper() for n in names):
            print(G + "  ready" + X)
            return True
        print(".", end="", flush=True)
        time.sleep(5)
    print(Y + "  not ready after " + str(limit) + "s - check the table" + X)
    return False


def confirm(msg):
    print("\n" + Y + B + "  " + msg + X)
    return input("  Type YES to continue: ").strip() == "YES"


def do_switch(action, env, flow):
    names = FLOWS[flow]
    state = "paused" if action == "pause" else "running"
    others = [e for e in ENVS if e != env]
    msg = "Set " + flow.upper() + " in " + env.upper() + " to " + state.upper()
    if state == "running":
        msg += "\n  " + flow.upper() + " will first be PAUSED in " + ", ".join(o.upper() for o in others) \
               + " (shared IPH queues)"
    if not confirm(msg):
        print("  Cancelled. Nothing changed.")
        return
    cmds = []
    if state == "running":
        cmds += [(o + " " + n + " -> paused", patch_cmd(o, n, "paused")) for o in others for n in names]
    pre = len(cmds)
    cmds += [(env + " " + n + " -> " + state, patch_cmd(env, n, state)) for n in names]
    ok = run_cmds(cmds[:pre])
    for o in others if state == "running" else []:
        ok = wait_for(o, "paused", names) and ok
    ok = run_cmds(cmds[pre:]) and ok
    ok = wait_for(env, state, names) and ok
    audit(action.upper(), env, flow.upper(), "OK" if ok else "CHECK")
    show("AFTER - new status")
    print(D + "\n  Logged to " + LOG)
    print("  Note: oc patch is not GitLab. A Helm deploy resets state to values.yaml." + X)


def do_restart(env):
    st = get_status(env) or {}
    failed = [n for n in NEFT + RTGS if st.get(n, {}).get("task") == "FAILED"]
    if not failed:
        print(G + "\n  No FAILED connectors in " + env.upper() + ". Nothing to restart." + X)
        return
    for n in failed:
        print(R + "  FAILED: " + n + "  " + reason(st[n]["trace"]) + X)
    if not confirm("Restart these " + str(len(failed)) + " connector(s) in " + env.upper()):
        print("  Cancelled. Nothing changed.")
        return
    ok = run_cmds([(env + " " + n + " restart", restart_cmd(env, n)) for n in failed])
    audit("RESTART", env, ",".join(failed), "OK" if ok else "CHECK")
    print(D + "  Waiting 60s for restart..." + X)
    time.sleep(60)
    show("AFTER RESTART")


# ---------- menu ----------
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


def ask_env():
    return ENVS[int(ask("Which environment?", [("1", "dev"), ("2", "sit"), ("3", "uat")])) - 1]


def ask_flow():
    f = ask("Which flow?", [("1", "Only NEFT"), ("2", "Only RTGS"), ("3", "Both NEFT + RTGS")])
    return {"1": "neft", "2": "rtgs", "3": "both"}[f]


def menu():
    show("BEFORE - current status")
    a = ask("What do you want to do?", [("1", "Show status only"), ("2", "PAUSE"), ("3", "RUN"),
                                        ("4", "Restart FAILED connectors"), ("0", "Exit")])
    if a in ("2", "3"):
        do_switch("pause" if a == "2" else "run", ask_env(), ask_flow())
    elif a == "4":
        do_restart(ask_env())


if __name__ == "__main__":
    try:
        menu()
    except (KeyboardInterrupt, EOFError):
        print("\n  Stopped. Nothing more will change.")
