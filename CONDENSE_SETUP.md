# Deploying Last-Mile Pulse on Condense — step by step

This is the exact order of operations on the Condense platform (Configure 2026
workspace). Platform references: [docs.condense.io](https://docs.condense.io)
— "Build your first pipeline" and the Applications/IDE pages.

## 0. Environment check

1. Sign in with your Condense invitation (check email for Condense + Kafka
   Management credentials).
2. Confirm you are in **your team's workspace**.
3. Run the provided sample pipeline once and confirm it goes green.

## 1. Create the topics (Kafka Management portal)

Create these six topics — **every name must start with your team prefix** (your
ACL only allows resources under it):

```
<team>.gps-events
<team>.order-events
<team>.enriched
<team>.eta
<team>.alerts
<team>.analytics
```

Keep partitions/retention within the published usage limits. Put the same
prefix in `.env` as `TEAM_PREFIX`.

## 2. Push this repo to GitHub

The Condense IDE pulls code from a connected Git provider, so the repo must be
on GitHub (private is fine during the build; **public by submission time**).

## 3. Create + publish the four transform applications

For each of `enrichment`, `eta-engine`, `sla-risk-detector`, `ops-aggregator`
(each folder under `transforms/` is self-contained: `app.py`,
`requirements.txt`, `Dockerfile`):

1. **Applications → Create Application**
   - Git provider: GitHub → select this repository, branch `main`
   - Application name: lowercase, e.g. `lmpenrichment` (3–63 chars; some
     registries enforce lowercase image tags, so stay lowercase everywhere)
   - "Publish as a custom": **Transform**
   - Version: `v1` → **Develop Application**
2. In the IDE, make sure the app's working files are that transform's three
   files. If the IDE opens the repo root, copy the folder's `app.py`,
   `requirements.txt`, `Dockerfile` to the app root using the IDE file
   explorer (or ask Vapr to do it). The container must build from the folder
   with the Dockerfile at its root.
3. **ENVs panel** — add (build/runtime):
   - `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL`,
     `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`
     (values from your credentials email — never commit them)
   - `TEAM_PREFIX=<team>`
   - Per-app topic overrides (defaults derive from TEAM_PREFIX, so usually
     nothing more is needed; the full list is in each app.py header)
4. **Build Application** — image name lowercase (e.g. `lmp-enrichment`), tag
   `v1`. Watch Build Logs until success.
5. **Test** (IDE Test panel): Publish a sample message to the input topic,
   Subscribe to the output topic, confirm events flow.
6. **Publish Application** → type Transform, version `v1`, Publish.
   (Published versions are immutable — bump to v2 for fixes.)
7. **Pipeline canvas → + Add Transform → Custom** → pick the app + version →
   set its **input/output topics** (table below) and the ENVs → **Deploy**.

| App | Input topic(s) | Output topic |
|---|---|---|
| enrichment | `<team>.gps-events`, `<team>.order-events` | `<team>.enriched` |
| eta-engine | `<team>.enriched` | `<team>.eta` |
| sla-risk-detector | `<team>.eta`, `<team>.enriched` | `<team>.alerts` |
| ops-aggregator | `<team>.eta`, `<team>.alerts` | `<team>.analytics` |

Blocks connect on the canvas automatically when one block's output topic
exactly matches the next block's input topic — double-check spelling.

### Ingestion / routing blocks

So the canvas shows the full ingest→process→route flow, also deploy from the
**Library** an Apache Kafka **Input** connector for `<team>.gps-events` and
`<team>.order-events`, and an **Output** connector (any available sink, e.g.
Kafka→NATS/MongoDB, or the starter kit's output) on `<team>.alerts`. If the
starter kit ships its own generator/input connector, prefer that and ask in
`#condense-help` which one is intended.

## 4. Platform rules to respect (from the official rulebook)

- **Max 10 connectors** deployed in the workspace — exceeding it can
  disqualify. Our pipeline uses 4 transforms + 2–3 connectors: within budget.
- **Drafts idle >3 h are auto-deleted** and the kickoff asked for **≤5 drafts**:
  delete every draft once its app is published. Code lives in Git, not drafts.
- Shared cluster: no uptime guarantee — the apps already do reconnect/retry.
  Don't load-test; stay inside your topic prefix.
- Never paste credentials into Discord, the repo, or an AI tool.

## 5. Verify end to end

1. Run `python generators/fleet_simulator.py` locally (producing to the shared
   cluster).
2. Pipeline canvas: all blocks Running/green; open each block's logs — you
   should see `[enrichment] ... [eta] ... [sla] ... [agg]` lines.
3. Start the dashboard locally; riders appear on the map.
4. `echo rider-1 >> control/slow_riders.txt` → AT_RISK alert within ~30 s.
5. Record this exact flow for the demo video (split-screen: dashboard +
   Condense canvas with live metrics/logs).

## 6. Judge access

In the submission form, link the Condense pipeline and describe access in the
README (workspace name + what judges should look at). Never put passwords in
the form; share access the way the organizers direct.
