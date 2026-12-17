#!/usr/bin/env python3
# mq-switch-v3.py - NEFT / RTGS MQ connector switch, one script for both bastions
# Python 3.6+. Needs "oc" logged in. Changes state only with oc patch on spec.state.
#
# Menu:      python3 mq-switch-v3.py
# Shortcuts: python3 mq-switch-v3.py show | pods | watch | log
#            python3 mq-switch-v3.py pause <env> <neft|rtgs|both> [--dry-run]
#            python3 mq-switch-v3.py run   <env> <neft|rtgs|both> [--dry-run]
#            python3 mq-switch-v3.py restart <env> [--dry-run]
import getpass, json, os, re, subprocess, sys, time

# ---------- settings ----------
CLUSTERS = [
    {"name": "NON-PROD", "api": "api.dev.sbiepay.sbi", "envs": ["dev", "sit", "uat", "int"]},
    {"name": "PRE-PROD", "api": "api.preprod.epay.sbi", "envs": ["pre-prod", "perf"]},
]
NEFT = ["neft-mq-source", "neft-mq-sink", "neft-mis-mq-source", "neft-mis-mq-sink"]
RTGS = ["rtgs-mq-source", "rtgs-mq-sink", "rtgs-mis-mq-source", "rtgs-mis-mq-sink"]
FLOWS = {"neft": NEFT, "rtgs": RTGS, "both": NEFT + RTGS}
LOG = os.path.expanduser("~/mq-switch-audit.log")
WAIT = 120

G, Y, R, C, B, D, X = "\033[92m", "\033[93m", "\033[91m", "\033[96m", "\033[1m", "\033[2m", "\033[0m"
COLOR = {"RUNNING": G, "PAUSED": Y, "FAILED": R, "STOPPED": R, "UNASSIGNED": R}
CL = None      # this cluster
OTHER = None   # the other cluster (not visible from here)
ENVS = []


# ---------- helpers ----------
def oc(args):
    p = subprocess.run(["oc"] + args, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                       universal_newlines=True)
    return p.returncode, p.stdout, p.stderr


def detect_cluster():
    global CL, OTHER, ENVS
    rc, out, err = oc(["whoami", "--show-server"])
    if rc != 0:
        print(R + "  Not logged in. Run oc login first." + X)
        sys.exit(1)
    for c in CLUSTERS:
        if c["api"] in out:
            CL = c
    if not CL:
        print(R + "  Unknown cluster: " + out.strip() + X)
        print("  Known: " + ", ".join(c["api"] for c in CLUSTERS))
        sys.exit(1)
    OTHER = [c for c in CLUSTERS if c is not CL][0]
    ENVS = CL["envs"]


def other_text():
    return OTHER["name"] + " (" + ", ".join(OTHER["envs"]) + ")"


def pipeline_note():
    print(D + "  Note: the next GitLab pipeline run resets state to what is in Git (values.yaml)." + X)


def audit(action, env, flow, result):
    line = "{} | {} | {} | {} | {} | {} | {}\n".format(
        time.strftime("%Y-%m-%d %H:%M:%S"), getpass.getuser(), CL["name"], action, env, flow, result)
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
    return trace.strip().splitlines()[0][:60]


def flow_of(name):
    return "NEFT" if name in NEFT else "RTGS"


# ---------- read status ----------
def get_status(env):
    """None = cannot read, {} = not configured, else {name: info}"""
    rc, out, err = oc(["get", "kafkaconnector", "-n", env + "-kafka", "-o", "json"])
    if rc != 0:
        print(R + "  Cannot read " + env + "-kafka: " + err.strip()[:100] + X)
        return None
    data = {}
    for item in json.loads(out).get("items", []):
        name = item["metadata"]["name"]
        if name not in NEFT + RTGS:
            continue
        cs = item.get("status", {}).get("connectorStatus", {})
        tasks = cs.get("tasks", [])
        t = tasks[0] if tasks else {}
        data[name] = {
            "want": item["spec"].get("state", "running").upper(),
            "conn": cs.get("connector", {}).get("state", "-"),
            "task": t.get("state", "<none>"),
            "pod": "-".join(t.get("worker_id", "-").split(".")[0].split("-")[-2:]),
            "trace": t.get("trace", "") or cs.get("connector", {}).get("trace", ""),
            "cluster": item["metadata"].get("labels", {}).get("strimzi.io/cluster", ""),
        }
    return data


def all_status():
    return {e: get_status(e) for e in ENVS}


def is_paused(s):
    return s["task"] in ("PAUSED", "<none>") and s["conn"] not in ("RUNNING", "FAILED")


def is_running(s):
    return s["conn"] == "RUNNING" and s["task"] == "RUNNING"


def is_ok(s):
    if s["want"] == "RUNNING":
        return is_running(s)
    if s["want"] == "PAUSED":
        return is_paused(s)
    return s["task"] in ("STOPPED", "<none>") and s["conn"] not in ("RUNNING", "FAILED")


def why(s):
    if s["conn"] == "FAILED" or s["task"] == "FAILED":
        return R + (reason(s["trace"]) or "see pod logs") + X
    if s["want"] == "RUNNING" and s["task"] == "<none>":
        return R + "task not started" + X
    if not is_ok(s):
        return Y + "not settled yet" + X
    return D + "-" + X


def is_active(s):
    return "RUNNING" in (s["want"], s["conn"], s["task"])


def conflicts(status):
    found = []
    for flow, names in (("NEFT", NEFT), ("RTGS", RTGS)):
        active = [e.upper() for e, st in status.items()
                  if st and any(n in st and is_active(st[n]) for n in names)]
        if len(active) > 1:
            found.append((flow, active))
    return found


def configured(status):
    return [e for e in ENVS if status.get(e)]


# ---------- display ----------
def banner(title):
    print("\n" + B + C + "=" * 78 + "\n  " + title + "   " + CL["name"] + " cluster   "
          + D + time.strftime("%H:%M:%S") + X)
    print(B + C + "=" * 78 + X)
    print(D + "  Not visible from here: " + other_text() + X)


def show(title, status=None):
    status = status or all_status()
    banner(title)
    for flow, envs in conflicts(status):
        print(R + B + "\n  !!! CONFLICT: " + flow + " is RUNNING in " + " and ".join(envs)
              + " - shared IPH queues. Pause one now !!!" + X)
    for env in ENVS:
        st = status[env]
        print("\n" + B + "  " + env.upper() + "-KAFKA" + X, end="")
        if st is None:
            print()
            continue
        if not st:
            print(D + "   not configured (no NEFT/RTGS connectors) - skipped" + X)
            continue
        print()
        print(D + "  {:<22}{:<6}{:<10}{:<11}{:<11}{:<11}{:<10}{}".format(
            "CONNECTOR", "FLOW", "DESIRED", "CONNECTOR", "TASK", "POD", "CHECK", "REASON") + X)
        for name in NEFT + RTGS:
            if name not in st:
                print("  {:<22}{:<6}{}".format(name, flow_of(name), R + "NOT FOUND" + X))
                continue
            s = st[name]
            ok = G + "OK        " + X if is_ok(s) else R + "MISMATCH  " + X
            print("  {:<22}{:<6}{}{:<10}{}{}{:<11}{}{}{:<11}{}{:<11}{}{}".format(
                name, flow_of(name),
                COLOR.get(s["want"], ""), s["want"], X,
                COLOR.get(s["conn"], D), s["conn"], X,
                COLOR.get(s["task"], D), s["task"], X,
                s["pod"], ok, why(s)))
    return status


def show_pods():
    banner("CONNECT POD HEALTH")
    status = all_status()
    for env in ENVS:
        st = status[env]
        print("\n" + B + "  " + env.upper() + "-KAFKA" + X, end="")
        if not st:
            print(D + "   not configured - skipped" + X)
            continue
        print()
        cluster = next((s["cluster"] for s in st.values() if s["cluster"]), env + "-kafka-connect-mq")
        rc, out, err = oc(["get", "pods", "-n", env + "-kafka", "-l",
                           "strimzi.io/cluster=" + cluster, "-o", "json"])
        if rc != 0:
            print(R + "  " + err.strip()[:100] + X)
            continue
        print(D + "  {:<38}{:<10}{:<8}{:<10}{}".format("POD", "STATUS", "READY", "RESTARTS", "NODE") + X)
        nodes = []
        for p in json.loads(out)["items"]:
            cst = p.get("status", {}).get("containerStatuses", [{}])
            ready = all(c.get("ready") for c in cst)
            restarts = sum(c.get("restartCount", 0) for c in cst)
            phase = p.get("status", {}).get("phase", "-")
            node = p.get("spec", {}).get("nodeName", "-").split(".")[0]
            nodes.append(node)
            print("  {:<38}{}{:<10}{}{:<8}{}{:<10}{}{}".format(
                p["metadata"]["name"], G if phase == "Running" else R, phase, X,
                G + "yes" + X + "     " if ready else R + "NO" + X + "      ",
                Y if restarts else "", restarts, X, node))
        if len(nodes) != len(set(nodes)):
            print(Y + "    > Two or more Connect pods are on the same node" + X)


def show_log():
    if not os.path.exists(LOG):
        print("  No audit log yet: " + LOG)
        return
    with open(LOG) as f:
        lines = f.readlines()[-20:]
    print("\n" + B + "  Last " + str(len(lines)) + " changes (" + LOG + ")" + X)
    for line in lines:
        print("  " + line.rstrip())


def watch():
    print("  Refreshing every 10s. Press Ctrl+C to stop.")
    try:
        while True:
            print("\033[2J\033[H", end="")
            show("WATCH MODE (Ctrl+C to stop)")
            time.sleep(10)
    except KeyboardInterrupt:
        print("\n  Watch stopped.")


# ---------- changes ----------
def patch_cmd(env, name, state):
    return ["patch", "kafkaconnector", name, "-n", env + "-kafka", "--type", "merge",
            "-p", json.dumps({"spec": {"state": state}})]


def show_cmd(args):
    return "oc " + " ".join("'" + a + "'" if "{" in a else a for a in args)


def run_cmds(cmds, dry):
    ok = True
    for label, args in cmds:
        if dry:
            print(C + "  [dry-run] " + X + show_cmd(args))
            continue
        rc, out, err = oc(args)
        ok = ok and rc == 0
        print("  " + (G + "done " if rc == 0 else R + "FAIL ") + X + label
              + ("" if rc == 0 else "  " + R + err.strip()[:100] + X))
    return ok


def wait_until(env, names, test, label):
    print(D + "  Waiting for " + env.upper() + " to show " + label + X, end="", flush=True)
    end = time.time() + WAIT
    bad = names
    while time.time() < end:
        st = get_status(env) or {}
        bad = [n for n in names if n not in st or not test(st[n])]
        if not bad:
            print(G + "  ready" + X)
            return []
        print(".", end="", flush=True)
        time.sleep(5)
    print(R + "  NOT ready after " + str(WAIT) + "s" + X)
    st = get_status(env) or {}
    for n in bad:
        s = st.get(n)
        if s:
            print(R + "    > {:<22} connector={:<10} task={:<10} {}".format(
                n, s["conn"], s["task"], reason(s["trace"])) + X)
        else:
            print(R + "    > " + n + " not found" + X)
    return bad


def yes(msg):
    print("\n" + Y + B + "  " + msg + X)
    return input("  Type YES to continue: ").strip() == "YES"


def do_switch(action, env, flow, dry=False):
    names = FLOWS[flow]
    state = "paused" if action == "pause" else "running"
    status = all_status()
    if not status.get(env):
        print(Y + "\n  " + env.upper() + " is not configured (no NEFT/RTGS connectors). Nothing to do." + X)
        return
    others = [e for e in configured(status) if e != env] if state == "running" else []

    if not dry:
        show("BEFORE - current status", status)
    msg = "Set " + flow.upper() + " in " + env.upper() + " to " + state.upper()
    if others:
        msg += "\n  First " + flow.upper() + " will be PAUSED in " + ", ".join(o.upper() for o in others) \
               + " and checked before RUN."
    if dry:
        print("\n" + Y + B + "  DRY RUN - nothing will change.\n  " + msg + X)
    if state == "running":
        print("\n" + R + B + "  This script cannot see the " + other_text() + " cluster." + X)
        print(Y + "  Log in there and check " + flow.upper() + " is PAUSED in every environment:" + X)
        for e in OTHER["envs"]:
            print("    oc get kafkaconnector -n " + e + "-kafka")
        if not dry and not yes("Have you checked " + OTHER["name"] + " and " + flow.upper() + " is PAUSED there?"):
            print("  Cancelled. Nothing changed.")
            return
    if not dry and not yes(msg):
        print("  Cancelled. Nothing changed.")
        return

    first = [(o + " " + n + " -> paused", patch_cmd(o, n, "paused")) for o in others for n in names]
    main = [(env + " " + n + " -> " + state, patch_cmd(env, n, state)) for n in names]
    if dry:
        run_cmds(first + main, True)
        return

    if others:
        print(B + "\n  Step 1: pause " + flow.upper() + " in other environments" + X)
        run_cmds(first, False)
        stuck = []
        for o in others:
            stuck += [o + " " + n for n in wait_until(o, names, is_paused, "PAUSED")]
        if stuck:
            print(R + B + "\n  STOP: these did not pause, so RUN was NOT done:" + X)
            for s in stuck:
                print(R + "    > " + s + X)
            audit("RUN", env, flow.upper(), "ABORTED - others not paused")
            show("AFTER - nothing was started", None)
            pipeline_note()
            return
        print(B + "\n  Step 2: " + action.upper() + " " + flow.upper() + " in " + env.upper() + X)
    run_cmds(main, False)
    test = is_running if state == "running" else is_paused
    bad = wait_until(env, names, test, "connector + task RUNNING" if state == "running" else "PAUSED")
    result = "OK" if not bad else "ERROR - " + ",".join(bad)
    audit(action.upper(), env, flow.upper(), result)
    show("AFTER - new status")
    if bad:
        print(R + B + "\n  ERROR: " + str(len(bad)) + " connector(s) not " + state.upper()
              + ". Check REASON column and pod logs." + X)
    else:
        print(G + B + "\n  SUCCESS: " + flow.upper() + " in " + env.upper() + " is " + state.upper()
              + (" (connector and task)" if state == "running" else "") + X)
    print(D + "  Logged to " + LOG + X)
    pipeline_note()


def do_restart(env, dry=False):
    st = get_status(env)
    if not st:
        print(Y + "\n  " + env.upper() + " is not configured or cannot be read. Nothing to restart." + X)
        return
    cmds = []
    for n in NEFT + RTGS:
        s = st.get(n)
        if not s:
            continue
        if s["conn"] == "FAILED":
            cmds.append((env + " " + n + " restart connector",
                         ["annotate", "kafkaconnector", n, "-n", env + "-kafka",
                          "strimzi.io/restart=true", "--overwrite"]))
        if s["task"] == "FAILED":
            cmds.append((env + " " + n + " restart task 0",
                         ["annotate", "kafkaconnector", n, "-n", env + "-kafka",
                          "strimzi.io/restart-task=0", "--overwrite"]))
        if "FAILED" in (s["conn"], s["task"]):
            print(R + "  FAILED: " + n + "  " + reason(s["trace"]) + X)
    if not cmds:
        print(G + "\n  No FAILED connectors in " + env.upper() + ". Nothing to restart." + X)
        return
    if dry:
        run_cmds(cmds, True)
        return
    if not yes("Restart " + str(len(cmds)) + " item(s) in " + env.upper()):
        print("  Cancelled. Nothing changed.")
        return
    ok = run_cmds(cmds, False)
    audit("RESTART", env, str(len(cmds)) + " item(s)", "OK" if ok else "CHECK")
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
    opts = [(str(i + 1), e) for i, e in enumerate(ENVS)]
    return ENVS[int(ask("Which environment?", opts)) - 1]


def ask_flow():
    f = ask("Which flow?", [("1", "Only NEFT"), ("2", "Only RTGS"), ("3", "Both NEFT + RTGS")])
    return {"1": "neft", "2": "rtgs", "3": "both"}[f]


def menu():
    show("CURRENT STATUS")
    a = ask("What do you want to do?", [
        ("1", "Show status only"), ("2", "PAUSE"), ("3", "RUN"),
        ("4", "Restart FAILED connectors"), ("5", "Pod health"), ("6", "Watch mode (refresh 10s)"),
        ("7", "Dry run (preview PAUSE/RUN commands)"), ("8", "Audit log (last 20)"), ("0", "Exit")])
    if a in ("2", "3"):
        do_switch("pause" if a == "2" else "run", ask_env(), ask_flow())
    elif a == "4":
        do_restart(ask_env())
    elif a == "5":
        show_pods()
    elif a == "6":
        watch()
    elif a == "7":
        act = ask("Preview which action?", [("1", "PAUSE"), ("2", "RUN")])
        do_switch("pause" if act == "1" else "run", ask_env(), ask_flow(), dry=True)
    elif a == "8":
        show_log()


def usage():
    print("Usage:\n  python3 mq-switch-v3.py                     (menu)\n"
          "  python3 mq-switch-v3.py show | pods | watch | log\n"
          "  python3 mq-switch-v3.py pause|run <env> <neft|rtgs|both> [--dry-run]\n"
          "  python3 mq-switch-v3.py restart <env> [--dry-run]\n"
          "  Environments on this cluster: " + ", ".join(ENVS))
    sys.exit(1)


def shortcut(argv):
    dry = "--dry-run" in argv
    args = [a for a in argv if not a.startswith("--")]
    cmd = args[0]
    if cmd == "show":
        show("CURRENT STATUS")
    elif cmd == "pods":
        show_pods()
    elif cmd == "watch":
        watch()
    elif cmd == "log":
        show_log()
    elif cmd in ("pause", "run") and len(args) == 3 and args[1] in ENVS and args[2] in FLOWS:
        do_switch(cmd, args[1], args[2], dry)
    elif cmd == "restart" and len(args) == 2 and args[1] in ENVS:
        do_restart(args[1], dry)
    else:
        usage()


if __name__ == "__main__":
    try:
        detect_cluster()
        if len(sys.argv) > 1:
            shortcut(sys.argv[1:])
        else:
            menu()
    except (KeyboardInterrupt, EOFError):
        print("\n  Stopped. Nothing more will change.")
